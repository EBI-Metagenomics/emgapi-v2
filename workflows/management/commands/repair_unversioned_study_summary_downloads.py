import re
import shutil
from pathlib import Path

from django.core.management.base import BaseCommand

from activate_django_first import EMG_CONFIG

from analyses.models import Study
from emgapiv2.config import normalise_mgnify_pipeline_version

# Layout of the study summaries of a study, in the FTP or the private results dir.
# <external_results_dir> is relative to the root, e.g. "PRJEB123/PRJEB12345".
#
# Before (unversioned), as registered by the flows before this repair:
#   {root}/PRJEB123/PRJEB12345/study-summaries/PRJEB12345_SILVA-SSU_study_summary.tsv
#   download: path="study-summaries/PRJEB12345_SILVA-SSU_study_summary.tsv"
#             alias="PRJEB12345_SILVA-SSU_study_summary.tsv"
#             download_group="study_summary.v6.amplicon"
#
# After (one folder per pipeline version, because each version makes files with the same names):
#   {root}/PRJEB123/PRJEB12345/study-summaries/v6/PRJEB12345_SILVA-SSU_study_summary.tsv
#   download: path="study-summaries/v6/PRJEB12345_SILVA-SSU_study_summary.tsv"
#             alias="v6/PRJEB12345_SILVA-SSU_study_summary.tsv"
#             download_group="study_summary.v6.amplicon" (not changed)
STUDY_SUMMARIES_FOLDER = "study-summaries"

# The version is only in the download group, e.g.:
#   "study_summary.v6.amplicon"        -> "v6"
#   "study_summary.v6.1.assembly.ko"   -> "v6.1"
#   "study_summary.v5.0.go_slim"       -> no match (v5 summaries imported from the legacy
#                                         database, with paths such as "version_5.0/...")
UNVERSIONED_GROUP_PATTERN = re.compile(r"^study_summary\.(v6(?:\.\d+)?)\.")


def get_version_of_unversioned_summary(download: dict) -> str | None:
    """
    Get the pipeline version of a study summary download that is not in a version folder.

    :param download: A download of a study, as stored in ``Study.downloads``
    :return: The normalised pipeline version (e.g. "v6"), or None if the download is not
        an unversioned v6 study summary
    """
    match = UNVERSIONED_GROUP_PATTERN.match(download.get("download_group") or "")
    path = Path(download.get("path", ""))
    # Unversioned: path is "study-summaries/<name>" and alias is "<name>".
    # Already repaired: path is "study-summaries/v6/<name>", so its parent does not match.
    if (
        match is None
        or path.parent != Path(STUDY_SUMMARIES_FOLDER)
        or download.get("alias") != path.name
    ):
        return None
    return normalise_mgnify_pipeline_version(match.group(1))


class Command(BaseCommand):
    help = (
        "Move v6 study summary downloads to the folder of their pipeline version: "
        "copy study-summaries/<name> to study-summaries/<version>/<name> in the FTP and "
        "the private results dirs, then change the path and the alias of the download. "
        "The original files are kept. "
        "DIRECT FILESYSTEM ACCESS TO THE FTP_RESULTS_DIR AND PRIVATE_RESULTS_DIR IS REQUIRED."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Report the changes, without copying files or saving studies.",
        )
        parser.add_argument(
            "--study",
            action="append",
            dest="studies",
            help="Repair only this study accession (MGYS). Can be given more than once.",
        )

    def handle(self, *args, **options):
        dry_run = options["dry_run"]
        studies = Study.objects.filter(external_results_dir__isnull=False)
        if options["studies"]:
            studies = studies.filter(accession__in=options["studies"])

        repaired_studies = 0
        repaired_downloads = 0
        for study in studies.iterator():
            repaired = self.repair_study(study, dry_run)
            if repaired:
                repaired_studies += 1
                repaired_downloads += repaired

        verb = "Would repair" if dry_run else "Repaired"
        self.stdout.write(
            self.style.SUCCESS(
                f"{verb} {repaired_downloads} downloads in {repaired_studies} studies."
            )
        )

    def repair_study(self, study: Study, dry_run: bool) -> int:
        """
        Copy the unversioned summary files of a study and change their downloads.

        The files are copied before the study is saved, so a download never points to a
        missing file. A file that is already in the version folder is not overwritten.

        :return: Number of downloads changed
        """
        # The files of a study can be in either root, e.g.:
        #   /nfs/ftp/public/databases/metagenomics/mgnify_results/PRJEB123/PRJEB12345/study-summaries
        #   /nfs/public/services/private-data/PRJEB123/PRJEB12345/study-summaries
        # Both are checked, so a study that changed privacy is also repaired.
        summaries_dirs = [
            Path(root) / study.external_results_dir / STUDY_SUMMARIES_FOLDER
            for root in (
                EMG_CONFIG.slurm.ftp_results_dir,
                EMG_CONFIG.slurm.private_results_dir,
            )
        ]
        aliases = {download.get("alias") for download in study.downloads}
        downloads = []
        repaired = 0

        for download in study.downloads:
            version = get_version_of_unversioned_summary(download)
            if version is None:
                downloads.append(download)
                continue

            # name:      "PRJEB12345_SILVA-SSU_study_summary.tsv"
            # new_alias: "v6/PRJEB12345_SILVA-SSU_study_summary.tsv"
            name = download["alias"]
            new_alias = str(Path(version) / name)
            # sources: ".../study-summaries/<name>" in the roots where the file exists
            # targets: ".../study-summaries/<version>/<name>" in both roots
            sources = [d / name for d in summaries_dirs if (d / name).is_file()]
            targets = [d / version / name for d in summaries_dirs]
            # Change the download only if a file is there for it to point to: the original
            # file to copy, or a copy from an earlier run of this command or of the flows.
            if not sources and not any(target.is_file() for target in targets):
                self.stderr.write(
                    f"{study.accession}: no file for {download['path']} in {summaries_dirs}, skipping"
                )
                downloads.append(download)
                continue

            for source in sources:
                target = source.parent / version / name
                if target.exists():
                    continue
                self.stdout.write(f"{study.accession}: copy {source} -> {target}")
                if not dry_run:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)

            repaired += 1
            if new_alias in aliases:
                # A later run already registered the versioned file: drop the duplicate.
                self.stdout.write(
                    f"{study.accession}: remove {name}, {new_alias} exists"
                )
                continue
            self.stdout.write(f"{study.accession}: rename {name} -> {new_alias}")
            downloads.append(
                {
                    **download,
                    "path": str(Path(STUDY_SUMMARIES_FOLDER) / version / name),
                    "alias": new_alias,
                }
            )

        if repaired and not dry_run:
            study.downloads = downloads
            study.save(update_fields=["downloads"])
        return repaired
