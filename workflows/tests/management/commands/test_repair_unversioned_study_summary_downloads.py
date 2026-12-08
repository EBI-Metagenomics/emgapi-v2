from pathlib import Path

import pytest
from django.core.management import call_command

from activate_django_first import EMG_CONFIG

from analyses.base_models.with_downloads_models import (
    DownloadFile,
    DownloadFileType,
    DownloadType,
)
from analyses.models import Study

STUDY_DIR = "PRJNA398/PRJNA398089"
TAXONOMY = "PRJNA398089_SILVA-SSU_study_summary.tsv"
KO = "PRJNA398089_ko_study_summary.tsv"
DWCR = "PRJNA398089_DADA2_SILVA_16S-V3-V4_dwcready.csv"
AMPLICON_GROUP = "study_summary.v6.amplicon"


def _add_download(study: Study, path: str, alias: str, download_group: str):
    study.add_download(
        DownloadFile(
            path=path,
            alias=alias,
            download_type=DownloadType.TAXONOMIC_ANALYSIS,
            file_type=DownloadFileType.TSV,
            download_group=download_group,
            short_description="short",
            long_description="long",
        )
    )


def _write(root: Path, path: str, text: str = "data\n") -> Path:
    file = root / STUDY_DIR / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text)
    return file


def _downloads(study: Study) -> dict[str, str]:
    study.refresh_from_db()
    return {d["alias"]: d["path"] for d in study.downloads}


@pytest.mark.django_db
def test_repair_unversioned_study_summary_downloads(
    raw_reads_mgnify_study, tmp_path, monkeypatch
):
    ftp = tmp_path / "ftp"
    private = tmp_path / "private"
    monkeypatch.setattr(EMG_CONFIG.slurm, "ftp_results_dir", str(ftp))
    monkeypatch.setattr(EMG_CONFIG.slurm, "private_results_dir", str(private))

    study = raw_reads_mgnify_study
    study.external_results_dir = STUDY_DIR
    study.save()
    _add_download(study, f"study-summaries/{TAXONOMY}", TAXONOMY, AMPLICON_GROUP)
    _add_download(study, f"study-summaries/{KO}", KO, "study_summary.v6.1.assembly.ko")
    # No file in the FTP or the private results dir: not changed.
    _add_download(study, f"study-summaries/{DWCR}", DWCR, AMPLICON_GROUP)
    # A v5 summary imported from the legacy database: not changed.
    _add_download(
        study,
        "version_5.0/project-summary/go.tsv",
        "go.tsv",
        "study_summary.v5.0.go_slim",
    )
    taxonomy = _write(ftp, f"study-summaries/{TAXONOMY}", "taxonomy\n")
    _write(private, f"study-summaries/{KO}")
    before = _downloads(study)

    call_command("repair_unversioned_study_summary_downloads", "--dry-run")
    assert _downloads(study) == before
    assert not (ftp / STUDY_DIR / "study-summaries" / "v6").exists()

    call_command("repair_unversioned_study_summary_downloads")
    expected = {
        f"v6/{TAXONOMY}": f"study-summaries/v6/{TAXONOMY}",
        f"v6.1/{KO}": f"study-summaries/v6.1/{KO}",
        DWCR: f"study-summaries/{DWCR}",
        "go.tsv": "version_5.0/project-summary/go.tsv",
    }
    assert _downloads(study) == expected
    assert (
        ftp / STUDY_DIR / "study-summaries" / "v6" / TAXONOMY
    ).read_text() == "taxonomy\n"
    assert (private / STUDY_DIR / "study-summaries" / "v6.1" / KO).is_file()
    # The original files are kept, for the links that already exist.
    assert taxonomy.is_file()

    call_command("repair_unversioned_study_summary_downloads")
    assert _downloads(study) == expected


@pytest.mark.django_db
def test_repair_unversioned_study_summary_downloads_removes_duplicates(
    raw_reads_mgnify_study, tmp_path, monkeypatch
):
    ftp = tmp_path / "ftp"
    monkeypatch.setattr(EMG_CONFIG.slurm, "ftp_results_dir", str(ftp))
    monkeypatch.setattr(
        EMG_CONFIG.slurm, "private_results_dir", str(tmp_path / "private")
    )

    study = raw_reads_mgnify_study
    study.external_results_dir = STUDY_DIR
    study.save()
    # A re-run of the flow added the versioned download next to the unversioned one.
    _add_download(study, f"study-summaries/{TAXONOMY}", TAXONOMY, AMPLICON_GROUP)
    _add_download(
        study, f"study-summaries/v6/{TAXONOMY}", f"v6/{TAXONOMY}", AMPLICON_GROUP
    )
    _write(ftp, f"study-summaries/{TAXONOMY}", "old\n")
    newer = _write(ftp, f"study-summaries/v6/{TAXONOMY}", "new\n")

    call_command(
        "repair_unversioned_study_summary_downloads", "--study", "MGYS99999999"
    )
    assert len(_downloads(study)) == 2

    call_command(
        "repair_unversioned_study_summary_downloads", "--study", study.accession
    )
    assert _downloads(study) == {f"v6/{TAXONOMY}": f"study-summaries/v6/{TAXONOMY}"}
    assert newer.read_text() == "new\n"
