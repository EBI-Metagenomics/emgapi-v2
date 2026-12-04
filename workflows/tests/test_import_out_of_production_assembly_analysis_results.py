import re
from pathlib import Path
from typing import List
from unittest.mock import patch

import pytest
from django.conf import settings

from analyses.models import Analysis
from analyses.models import Study as AnalysisStudy
from workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results import (
    _parse_and_validate_samplesheet,
    _validate_results_structure,
    import_out_of_production_analysis_results,
    import_out_of_production_assembly_analysis_results,
)
from workflows.models import AssemblyAnalysisPipeline
from workflows.prefect_utils.testing_utils import (
    generate_assembly_v6_pipeline_results,
    run_flow_and_capture_logs,
    should_not_mock_httpx_requests_to_prefect_server,
)
from workflows.tests.test_analysis_assembly_study_flow import (
    setup_map_batch_fixtures,
    setup_virify_batch_fixtures,
)

EMG_CONFIG = settings.EMG_CONFIG


# ============================================================================
# Unit Tests
# ============================================================================


@pytest.mark.django_db
class TestImportOutOfProductionAssemblyAnalysisResults:

    @patch(
        "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.get_run_logger"
    )
    def test_validate_results_structure_missing_pipeline_dir_error(
        self, mock_get_run_logger, tmp_path, prefect_harness
    ):
        """Test warning when pipeline directories are missing."""
        accession = "ERZ18440741"
        results_path = tmp_path / "results"
        results_path.mkdir()
        for pipeline in (
            AssemblyAnalysisPipeline.ASA,
            AssemblyAnalysisPipeline.VIRIFY,
        ):  # MAP directory is missing
            pipeline_path = results_path / pipeline.value / accession
            pipeline_path.mkdir(parents=True, exist_ok=True)

        with pytest.raises(
            FileNotFoundError,
            match=f"Pipeline directory {AssemblyAnalysisPipeline.MAP.value} not found ",
        ):
            _validate_results_structure(results_path, [accession])

    def test_flow_raises_when_results_dir_missing(self, tmp_path, prefect_harness):
        """Flow should fail fast if the results directory does not exist."""
        missing_results_dir = tmp_path / "does-not-exist"
        samplesheet_path = tmp_path / "samplesheet.csv"
        samplesheet_path.write_text(
            "sample,assembly_fasta\nERZ18440741,/path/to/ERZ18440741.fa.gz\n"
        )

        with pytest.raises(FileNotFoundError, match="Results directory does not exist"):
            import_out_of_production_assembly_analysis_results(
                results_dir=str(missing_results_dir),
                samplesheet_path=str(samplesheet_path),
            )

    def test_flow_raises_when_samplesheet_missing(self, tmp_path, prefect_harness):
        """Flow should fail fast if the samplesheet file does not exist."""
        results_dir = tmp_path / "results"
        results_dir.mkdir()
        missing_samplesheet_path = tmp_path / "does-not-exist.csv"

        with pytest.raises(FileNotFoundError, match="Samplesheet file does not exist"):
            import_out_of_production_assembly_analysis_results(
                results_dir=str(results_dir),
                samplesheet_path=str(missing_samplesheet_path),
            )

    @patch(
        "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.get_run_logger"
    )
    def test_parse_and_validate_samplesheet_missing_required_columns_error(
        self, mock_get_run_logger, tmp_path, prefect_harness
    ):
        """Test error when the samplesheet is missing a required column."""
        samplesheet_path = tmp_path / "samplesheet.csv"
        samplesheet_path.write_text(
            "sample,contaminant_reference,human_reference,phix_reference\n"
            "ERZ18440741,,,\n"
        )

        with pytest.raises(ValueError, match="missing required columns"):
            _parse_and_validate_samplesheet(samplesheet_path)

    @patch(
        "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.get_run_logger"
    )
    def test_parse_and_validate_samplesheet_no_assembly_accessions_error(
        self, mock_get_run_logger, tmp_path, prefect_harness
    ):
        """Test error when the samplesheet has no rows with a sample accession."""
        samplesheet_path = tmp_path / "samplesheet.csv"
        samplesheet_path.write_text(
            "sample,assembly_fasta,contaminant_reference,human_reference,phix_reference\n"
            ",/path/to/some.fa.gz,,,\n"
        )

        with pytest.raises(ValueError, match="No assembly accessions found"):
            _parse_and_validate_samplesheet(samplesheet_path)


@pytest.mark.django_db
class TestImportOutOfProductionPipelineResults:
    """Test the import of one pipeline (import_out_of_production_analysis_results)."""

    @patch(
        "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.get_run_logger"
    )
    def test_missing_virify_assembly_folder_is_not_an_error(
        self, mock_get_run_logger, tmp_path
    ):
        """VIRify made no folder for an assembly without viral sequences."""
        accession = "ERZ18440741"
        for pipeline in AssemblyAnalysisPipeline:
            (tmp_path / pipeline.value).mkdir()
        for pipeline in (AssemblyAnalysisPipeline.ASA, AssemblyAnalysisPipeline.MAP):
            (tmp_path / pipeline.value / accession).mkdir()

        _validate_results_structure(tmp_path, [accession])

        (tmp_path / AssemblyAnalysisPipeline.MAP.value / accession).rmdir()
        with pytest.raises(FileNotFoundError, match="Results folder"):
            _validate_results_structure(tmp_path, [accession])

    @patch(
        "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.validate_and_import_analyses"
    )
    def test_qc_failed_analysis_is_not_validated(
        self,
        mock_validate_and_import,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        analyses = [
            Analysis.objects.create(
                study=raw_reads_mgnify_study,
                sample=raw_reads_mgnify_sample[i],
                ena_study=raw_reads_mgnify_study.ena_study,
                assembly=mgnify_assemblies[i],
            )
            for i in range(2)
        ]
        qc_failed = analyses[1]
        qc_failed.mark_status(
            Analysis.AnalysisStates.ANALYSIS_QC_FAILED, reason="Too few contigs"
        )
        (tmp_path / AssemblyAnalysisPipeline.VIRIFY.value).mkdir()
        mock_validate_and_import.return_value = []

        import_out_of_production_analysis_results(
            [a.id for a in analyses], tmp_path, AssemblyAnalysisPipeline.VIRIFY
        )

        processed = mock_validate_and_import.call_args.args[0]
        assert [a.id for a in processed] == [analyses[0].id]
        qc_failed.refresh_from_db()
        assert (
            qc_failed.status[f"{Analysis.AnalysisStates.ANALYSIS_QC_FAILED}_reason"]
            == "Too few contigs"
        )

    @pytest.mark.parametrize("with_folder", [True, False])
    def test_virify_without_results_is_not_a_failure(
        self,
        with_folder,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """No final GFF (or no folder): VIRify found no viral sequence."""
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )
        virify_dir = tmp_path / AssemblyAnalysisPipeline.VIRIFY.value
        virify_dir.mkdir()
        if with_folder:
            (
                virify_dir
                / analysis.assembly.first_accession
                / EMG_CONFIG.virify_pipeline.final_gff_folder
            ).mkdir(parents=True)

        import_out_of_production_analysis_results(
            [analysis.id], tmp_path, AssemblyAnalysisPipeline.VIRIFY
        )

        analysis.refresh_from_db()
        assert not analysis.status[Analysis.AnalysisStates.ANALYSIS_QC_FAILED]


# ============================================================================
# Setup Functions
# ============================================================================


def setup_fixtures_of_completed_assembly_analysis(assembly_test_scenario):
    """Create files and folders to simulate completed ASA, VIRify, and MAP analyses."""

    # Find a way to define some tmp folder
    workspace = assembly_test_scenario.workspace_dir
    # Create input fasta files
    fasta_dir = workspace / "assembly_fastas"
    create_input_fasta_files(
        fasta_dir,
        [
            assembly_test_scenario.assembly_accession_success,
        ],
    )
    # Create the ASA samplesheet
    samplesheet_dir = workspace / "samplesheets"
    samplesheet_dir.mkdir(parents=True, exist_ok=True)
    samplesheet_path = samplesheet_dir / "assembly_samplesheet.csv"
    create_samplesheet_with_assemblies(
        samplesheet_path,
        fasta_dir,
        [
            assembly_test_scenario.assembly_accession_success,
        ],
    )
    # Generate ASA pipeline results
    generate_assembly_v6_pipeline_results(
        asa_workspace=workspace / AssemblyAnalysisPipeline.ASA.value,
        assemblies=[(assembly_test_scenario.assembly_accession_success, "success")],
        copy_from_fixtures=assembly_test_scenario.fixture_source_dir,
    )
    # Generate MAP and Virify pipeline results
    setup_virify_batch_fixtures(
        workspace / AssemblyAnalysisPipeline.VIRIFY.value, assembly_test_scenario
    )
    setup_map_batch_fixtures(
        workspace / AssemblyAnalysisPipeline.MAP.value, assembly_test_scenario
    )

    return workspace, samplesheet_path


def create_samplesheet_with_assemblies(
    samplesheet_path: Path, fasta_dir: Path, assembly_accessions: List[str]
):
    """Create a samplesheet CSV file with given assembly accessions."""
    with samplesheet_path.open("w") as f:
        f.write(
            "sample,assembly_fasta,contaminant_reference,human_reference,phix_reference\n"
        )
        for acc in assembly_accessions:
            fasta_path = fasta_dir / f"{acc}.fa.gz"
            f.write(f"{acc},{fasta_path},,,\n")


def create_input_fasta_files(fasta_dir: Path, assembly_accessions: List[str]):
    """Create dummy input fasta files for given assembly accessions."""
    for acc in assembly_accessions:
        fasta_path = fasta_dir / f"{acc}.fa.gz"
        fasta_path.parent.mkdir(parents=True, exist_ok=True)
        with fasta_path.open("w") as f:
            f.write(f">Dummy contig for {acc}\n")
            f.write("ATGC" * 10 + "\n")


# ============================================================================
# Integration Tests
# ============================================================================


@pytest.mark.django_db
class TestImportOutOfProductionAssemblyAnalysisResultsRealData:
    """Integration tests using real data from data/ folder."""

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.httpx_mock(
        should_mock=should_not_mock_httpx_requests_to_prefect_server
    )
    @pytest.mark.parametrize(
        "mock_suspend_flow_run",
        [
            "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results"
        ],
        indirect=True,
    )
    @pytest.mark.prefect_harness
    def test_import_out_of_production_assembly_analysis_results_real_data(
        self,
        admin_user,
        httpx_mock,
        mock_suspend_flow_run,
        prefect_harness,
        mocker,
        top_level_biomes,
        assembly_test_scenario,
        biome_choices,
        user_choices,
        analyse_study_input_mocker,
    ):
        """
        Test complete import_out_of_production_assembly_analysis_results flow.

        What is tested here:
        1. Parsing of the samplesheet
        2. Validation of the results directory structure
        3. Creates Study, Analysis and related objects for each assembly
        4. Processes ASA/VIRify/MAP results
        5. Creates study summaries

        What is not tested here:
        - Actual ENA API calls (these are mocked)
        - Actual copying of results to production (it is mocked)

        Note: This test requires:
        - Database access to store results
        - Prefect context for flow execution
        """

        mocked_results_dir, samplesheet_path = (
            setup_fixtures_of_completed_assembly_analysis(assembly_test_scenario)
        )

        # Mock ENA response to fetch study accession
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=analysis&query=.*{re.escape(assembly_test_scenario.assembly_accession_success)}.*"
            ),
            json=[
                {
                    "study_accession": assembly_test_scenario.study_accession,
                },
            ],
        )

        # Mock ENA response for study fetching
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=study&query=.*{re.escape(assembly_test_scenario.study_accession)}.*"
            ),
            json=[
                {
                    "study_accession": assembly_test_scenario.study_accession,
                    "secondary_study_accession": assembly_test_scenario.study_secondary,
                    "study_title": "Metagenomic sequencing of honey bee samples",
                },
            ],
            is_reusable=True,
        )

        # Mock ENA response for fetching assemblies
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=analysis&query=.*{re.escape(assembly_test_scenario.study_accession)}.*"
            ),
            json=[
                {
                    "sample_accession": assembly_test_scenario.sample_accession,
                    "sample_title": "my data",
                    "secondary_sample_accession": assembly_test_scenario.sample_accession,
                    "run_accession": assembly_test_scenario.run_accession,
                    "analysis_accession": assembly_test_scenario.assembly_accession_success,
                    "completeness_score": "95.0",
                    "contamination_score": "1.2",
                    "scientific_name": "metagenome",
                    "location": "hinxton",
                    "lat": "52",
                    "lon": "0",
                    "generated_ftp": f"ftp.sra.ebi.ac.uk/vol1/sequence/{assembly_test_scenario.assembly_accession_success}/contig.fa.gz",
                },
            ],
        )

        # Mock ENA response for fetching samples
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=sample&query=.*{re.escape(assembly_test_scenario.sample_accession)}.*"
            ),
            json=[
                {
                    "sample_accession": assembly_test_scenario.sample_accession,
                    "sample_title": "my data",
                    "secondary_sample_accession": assembly_test_scenario.sample_accession,
                    "host": "Homo sapiens",
                    "center_name": "Harvard T.H. Chan School of Public Health",
                },
            ],
        )

        # Mock ENA response for fetching runs
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=read_run&query=.*{re.escape(assembly_test_scenario.study_accession)}.*"
            ),
            json=[
                {
                    "sample_accession": assembly_test_scenario.sample_accession,
                    "sample_title": "my data",
                    "secondary_sample_accession": assembly_test_scenario.sample_accession,
                    "run_accession": assembly_test_scenario.run_accession,
                    "fastq_md5": "123;abc",
                    "fastq_ftp": f"ftp.sra.example.org/vol/fastq/{assembly_test_scenario.run_accession}/{assembly_test_scenario.run_accession}_1.fastq.gz;ftp.sra.example.org/vol/fastq/{assembly_test_scenario.run_accession}/{assembly_test_scenario.run_accession}_2.fastq.gz",
                    "library_layout": "PAIRED",
                    "library_strategy": "WGS",
                    "library_source": "METAGENOMIC",
                    "scientific_name": "metagenome",
                    "host_tax_id": "7460",
                    "host_scientific_name": "Apis mellifera",
                    "instrument_platform": "ILLUMINA",
                    "instrument_model": "Illumina MiSeq",
                    "lat": "52",
                    "lon": "0",
                    "location": "hinxton",
                },
            ],
        )

        def suspend_side_effect(wait_for_input=None, **kwargs):
            if wait_for_input.__name__ == "ImportAssemblyAnalysisInput":
                return analyse_study_input_mocker(
                    biome=biome_choices[assembly_test_scenario.biome_path],
                    watchers=[user_choices[admin_user.username]],
                    webin_owner=None,
                )
            return None

        mock_suspend_flow_run.side_effect = suspend_side_effect

        def mark_copied_analyses_ready(*, analysis_ids, **kwargs):
            # Mirrors what the real copy task does via
            # update_analysis_statuses_from_copy_results on a successful copy.
            for analysis in Analysis.objects.filter(id__in=analysis_ids):
                analysis.mark_status(
                    Analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED
                )

        mock_copy_external = mocker.patch(
            "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.copy_out_of_production_assembly_analysis_results",
            side_effect=mark_copied_analyses_ready,
        )
        mock_copy_summaries = mocker.patch(
            "workflows.flows.analysis.assembly.flows.import_out_of_production_assembly_analysis_results.copy_v6_study_summaries"
        )

        result = run_flow_and_capture_logs(
            import_out_of_production_assembly_analysis_results,
            results_dir=str(mocked_results_dir),
            samplesheet_path=str(samplesheet_path),
        )

        # only to make linter happy
        mock_copy_external.assert_called_once()
        mock_copy_summaries.assert_called_once()
        assert mock_copy_summaries.call_args.kwargs["pipeline_version"] == "v6.1"
        assert result is not None

        # Verify study was created/updated
        study = AnalysisStudy.objects.filter(
            ena_study__accession__in=[assembly_test_scenario.study_accession]
        ).first()
        assert study is not None, "Study was not created in the database"
        assert study.results_dir == str(
            Path(EMG_CONFIG.slurm.default_workdir)
            / assembly_test_scenario.study_accession
        )
        assert study.biome is not None, "Study biome was not set"
        assert study.features.has_v6_analyses is True

        # Study-level summaries are written straight to the pipeline results dir
        # (not the batch-partials "summaries" subdir) and added to downloads.
        # The out-of-production results are of the configured pipeline version (v6.1).
        pipeline_config = EMG_CONFIG.assembly_analysis_pipeline
        study_summaries_dir = (
            study.results_dir_path / f"{pipeline_config.pipeline_name}_v6.1"
        )
        assert list(
            study_summaries_dir.glob(f"{study.first_accession}*_study_summary.tsv")
        ), f"Expected study summaries in {study_summaries_dir}"
        assert not list(
            (study_summaries_dir / "summaries").glob("*_study_summary.tsv")
        ), "Study summaries should not be left in the partials dir"
        assert any(
            dl.get("download_group", "").startswith("study_summary.v6.1.assembly")
            for dl in study.downloads
        ), "Expected study summaries to have been added to downloads"

        analysis = study.analyses.filter(
            assembly__ena_accessions__contains=[
                assembly_test_scenario.assembly_accession_success
            ]
        ).first()
        assert analysis is not None, "Analysis for assembly was not created"

        assert analysis.status[Analysis.AnalysisStates.ANALYSIS_QC_FAILED] is False
        assert analysis.downloads, "Expected downloads to have been imported"
        assert analysis.is_ready is True

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.httpx_mock(
        should_mock=should_not_mock_httpx_requests_to_prefect_server
    )
    @pytest.mark.prefect_harness
    def test_import_out_of_production_assembly_analysis_results_multiple_studies_error(
        self, httpx_mock, prefect_harness, tmp_path
    ):
        """Flow should refuse a samplesheet whose assemblies belong to different studies."""
        assembly_accession_1 = "ERZ18440741"
        assembly_accession_2 = "ERZ18440742"
        study_accession_1 = "PRJEB00001"
        study_accession_2 = "PRJEB00002"

        results_dir = tmp_path / "results"
        for pipeline in AssemblyAnalysisPipeline:
            for accession in [assembly_accession_1, assembly_accession_2]:
                (results_dir / pipeline.value / accession).mkdir(
                    parents=True, exist_ok=True
                )

        samplesheet_path = tmp_path / "samplesheet.csv"
        samplesheet_path.write_text(
            "sample,assembly_fasta\n"
            f"{assembly_accession_1},/path/to/{assembly_accession_1}.fa.gz\n"
            f"{assembly_accession_2},/path/to/{assembly_accession_2}.fa.gz\n"
        )

        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=analysis&query=.*{re.escape(assembly_accession_1)}.*"
            ),
            json=[{"study_accession": study_accession_1}],
        )
        httpx_mock.add_response(
            url=re.compile(
                f"{re.escape(EMG_CONFIG.ena.portal_search_api)}\\?result=analysis&query=.*{re.escape(assembly_accession_2)}.*"
            ),
            json=[{"study_accession": study_accession_2}],
        )

        with pytest.raises(
            ValueError,
            match="Samplesheet contains assemblies from multiple studies",
        ):
            import_out_of_production_assembly_analysis_results(
                results_dir=str(results_dir),
                samplesheet_path=str(samplesheet_path),
            )
