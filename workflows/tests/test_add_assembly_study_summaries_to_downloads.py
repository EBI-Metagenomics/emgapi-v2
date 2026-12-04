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

    @pytest.mark.parametrize(
        "existing_pipeline_name, existing_pipeline_version, existing_sources, replaced",
        [
            # Amplicon summaries have other file names: they stay
            ("amplicon", "v6", ["SILVA-SSU", "PR2"], False),
            ("amplicon", "v6.1", ["SILVA-SSU", "PR2"], False),
            ("amplicon", "v6.2", ["SILVA-SSU", "PR2"], False),
            # Older ASA summaries have the same file names: the newer version replaces them
            ("assembly", "v6", ["taxonomy", "ko"], True),
            ("assembly", "v6.1", ["taxonomy", "ko"], True),
        ],
    )
    def test_adds_to_study_with_other_study_summaries(
        self,
        prefect_harness,
        tmp_path,
        existing_pipeline_name,
        existing_pipeline_version,
        existing_sources,
        replaced,
    ):
        """
        Test that ASA v6.1 summaries are added to a study that already has study summaries.

        The study summaries of other pipeline types stay. One ASA version is published at a time
        (see get_assembly_study_summaries_version_to_publish), so ASA v6.1 summaries replace the
        ASA summaries of the same file name.
        """
        ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
        study = Study.objects.create(
            ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
        )
        study.inherit_accessions_from_related_ena_object("ena_study")

        existing_aliases = [
            f"{study.first_accession}_{source}_study_summary.tsv"
            for source in existing_sources
        ]
        for source, alias in zip(existing_sources, existing_aliases):
            study.add_download(
                DownloadFile(
                    path=Path("study-summaries") / alias,
                    download_type=DownloadType.TAXONOMIC_ANALYSIS,
                    download_group=f"study_summary.{existing_pipeline_version}.{existing_pipeline_name}.{source}",
                    file_type=DownloadFileType.TSV,
                    short_description=f"Existing {source} summary",
                    long_description=f"Existing {source} summary",
                    alias=alias,
                )
            )

        summary_dir = tmp_path / "asa_v6.1"
        summary_dir.mkdir()
        for source in ["taxonomy", "ko", "pfam"]:
            (
                summary_dir / f"{study.first_accession}_{source}_study_summary.tsv"
            ).write_text("data\n")

        added_count = add_assembly_study_summaries_to_downloads(
            study.accession, pipeline_version="v6.1"
        )

        assert added_count == 3
        study.refresh_from_db()
        downloads_by_alias = {d.alias: d for d in study.downloads_as_objects}
        # Each alias is present only once
        assert len(downloads_by_alias) == len(study.downloads)

        asa_groups = {
            f"study_summary.v6.1.assembly.{source}"
            for source in ["taxonomy", "ko", "pfam"]
        }
        assert asa_groups <= {d.download_group for d in downloads_by_alias.values()}

        for source, alias in zip(existing_sources, existing_aliases):
            if replaced:
                assert (
                    downloads_by_alias[alias].download_group
                    == f"study_summary.v6.1.assembly.{source}"
                )
            else:
                assert (
                    downloads_by_alias[alias].download_group
                    == f"study_summary.{existing_pipeline_version}.{existing_pipeline_name}.{source}"
                )

        expected_count = 3 if replaced else 3 + len(existing_sources)
        assert len(study.downloads) == expected_count
