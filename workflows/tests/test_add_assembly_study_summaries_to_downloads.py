from pathlib import Path

import pytest

from analyses.base_models.with_downloads_models import (
    DownloadFile,
    DownloadFileType,
    DownloadType,
)
from analyses.models import Study
from ena.models import Study as ENAStudy
from workflows.flows.analysis.assembly.tasks.add_assembly_study_summaries_to_downloads import (
    add_assembly_study_summaries_to_downloads,
)


@pytest.mark.django_db
class TestAddAssemblyStudySummariesToDownloads:
    """Test the add_assembly_study_summaries_to_downloads task."""

    def test_adds_study_summaries_and_returns_count(self, prefect_harness, tmp_path):
        """Test that study summaries are added with the correct count and metadata."""
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        # Create taxonomy and functional summary files in the asa_v6.1 subdirectory (the configured version)
        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        sources = ["taxonomy", "ko", "pfam"]
        for source in sources:
            (
                summary_dir / f"{study.first_accession}_{source}_study_summary.tsv"
            ).write_text("data\n")

        added_count = add_assembly_study_summaries_to_downloads(study.accession)

        # Verify the count and downloads
        assert added_count == 3
        study.refresh_from_db()
        assert len(study.downloads_as_objects) == 3

        # Verify taxonomy has the correct type
        taxonomy_download = next(
            d
            for d in study.downloads_as_objects
            if d.download_group == "study_summary.v6.1.assembly.taxonomy"
        )
        assert taxonomy_download.download_type == DownloadType.TAXONOMIC_ANALYSIS

        # Verify functional has the correct type
        ko_download = next(
            d
            for d in study.downloads_as_objects
            if d.download_group == "study_summary.v6.1.assembly.ko"
        )
        assert ko_download.download_type == DownloadType.FUNCTIONAL_ANALYSIS

    def test_idempotent_clears_and_readds(self, prefect_harness, tmp_path):
        """Test that running twice is idempotent."""
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        (
            summary_dir / f"{study.first_accession}_taxonomy_study_summary.tsv"
        ).write_text("data\n")

        # Run twice
        add_assembly_study_summaries_to_downloads(study.accession)
        study.refresh_from_db()
        first_count = len(study.downloads)

        add_assembly_study_summaries_to_downloads(study.accession)
        study.refresh_from_db()

        # Should still have the same count (no duplicates)
        assert len(study.downloads) == first_count

    def test_skips_unrecognized_files_and_empty_dirs(self, prefect_harness, tmp_path):
        """Test that invalid files are skipped and empty dirs return 0."""
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        # Create valid and invalid files in the asa_v6.1 subdirectory (the configured version)
        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        (
            summary_dir / f"{study.first_accession}_taxonomy_study_summary.tsv"
        ).write_text("data\n")
        (summary_dir / f"{study.first_accession}_invalid_study_summary.tsv").write_text(
            "data\n"
        )

        added_count = add_assembly_study_summaries_to_downloads(study.accession)
        assert added_count == 1

        # Test a directory with no asa_v6.1 subdir (summary_dir missing)
        study2 = Study.objects.create(
            ena_study=ENAStudy.objects.create(accession="PRJEB99999", title="Empty"),
            title="Empty",
            results_dir=str(tmp_path / "empty"),
        )
        (tmp_path / "empty").mkdir()
        assert add_assembly_study_summaries_to_downloads(study2.accession) == 0

    def test_first_run_persists_to_db(self, prefect_harness, tmp_path):
        """Test that first run (starting from zero) correctly persists downloads to DB."""
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        # Verify starting with no downloads
        assert len(study.downloads) == 0

        # Create summary files in the asa_v6.1 subdirectory (the configured version)
        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        (
            summary_dir / f"{study.first_accession}_taxonomy_study_summary.tsv"
        ).write_text("data\n")
        (summary_dir / f"{study.first_accession}_ko_study_summary.tsv").write_text(
            "data\n"
        )

        # Run the task
        added_count = add_assembly_study_summaries_to_downloads(study.accession)
        assert added_count == 2

        # Refresh from DB and verify persistence
        study.refresh_from_db()
        assert len(study.downloads) == 2

        # Verify the downloads are actually in the database by fetching fresh instance
        fresh_study = Study.objects.get(accession=study.accession)
        assert len(fresh_study.downloads) == 2

    def test_uses_given_pipeline_version(self, prefect_harness, tmp_path):
        """Test that an explicit pipeline version sets the directory and the download group.

        The out-of-production import uses this for v6 results.
        """
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        summary_dir = tmp_path / "asa_v6"
        summary_dir.mkdir()
        (
            summary_dir / f"{study.first_accession}_taxonomy_study_summary.tsv"
        ).write_text("data\n")

        added_count = add_assembly_study_summaries_to_downloads(
            study.accession, pipeline_version="v6"
        )

        assert added_count == 1
        study.refresh_from_db()
        assert [d.download_group for d in study.downloads_as_objects] == [
            "study_summary.v6.assembly.taxonomy"
        ]
        file_name = f"{study.first_accession}_taxonomy_study_summary.tsv"
        assert [(d.path, d.alias) for d in study.downloads_as_objects] == [
            (f"study-summaries/v6/{file_name}", f"v6/{file_name}")
        ]

    @pytest.mark.parametrize(
        "existing_folder, existing_group_prefix, existing_sources",
        [
            # Amplicon summaries are in the study-summaries root
            ("", "study_summary.v6.amplicon", ["SILVA-SSU", "PR2"]),
            ("", "study_summary.v6.1.amplicon", ["SILVA-SSU", "PR2"]),
            ("", "study_summary.v6.2.amplicon", ["SILVA-SSU", "PR2"]),
            # ASA v6 summaries in their version folder: same file names as v6.1
            ("v6/", "study_summary.v6.assembly", ["taxonomy", "ko"]),
            # ASA summaries published in the root before the version folders
            ("", "study_summary.v6.assembly", ["taxonomy", "ko"]),
        ],
    )
    def test_adds_to_study_with_other_study_summaries(
        self,
        prefect_harness,
        tmp_path,
        existing_folder,
        existing_group_prefix,
        existing_sources,
    ):
        """
        Test that ASA v6.1 summaries are added to a study that already has study summaries.

        Each ASA version has its own folder (study-summaries/v6.1/), so the study summaries of
        the other pipeline types and of the other ASA versions all stay.
        """
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        existing_downloads = {}
        for source in existing_sources:
            alias = (
                f"{existing_folder}{study.first_accession}_{source}_study_summary.tsv"
            )
            existing_downloads[alias] = f"{existing_group_prefix}.{source}"
            study.add_download(
                DownloadFile(
                    path=Path("study-summaries") / alias,
                    download_type=DownloadType.TAXONOMIC_ANALYSIS,
                    download_group=f"{existing_group_prefix}.{source}",
                    file_type=DownloadFileType.TSV,
                    short_description=f"Existing {source} summary",
                    long_description=f"Existing {source} summary",
                    alias=alias,
                )
            )

        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        new_sources = ["taxonomy", "ko", "pfam"]
        for source in new_sources:
            (
                summary_dir / f"{study.first_accession}_{source}_study_summary.tsv"
            ).write_text("data\n")

        added_count = add_assembly_study_summaries_to_downloads(
            study.accession, pipeline_version="v6.1"
        )

        assert added_count == 3
        study.refresh_from_db()
        downloads_by_alias = {d.alias: d for d in study.downloads_as_objects}
        assert len(study.downloads) == len(existing_sources) + len(new_sources)

        # The existing summaries are not changed
        for alias, download_group in existing_downloads.items():
            assert downloads_by_alias[alias].download_group == download_group

        # The v6.1 summaries are in their own folder
        for source in new_sources:
            file_name = f"{study.first_accession}_{source}_study_summary.tsv"
            download = downloads_by_alias[f"v6.1/{file_name}"]
            assert download.path == f"study-summaries/v6.1/{file_name}"
            assert download.download_group == f"study_summary.v6.1.assembly.{source}"
