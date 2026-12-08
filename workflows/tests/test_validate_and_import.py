import shutil
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from analyses.models import Analysis
from workflows.data_io_utils.filenames import accession_prefix_separated_dir_path
from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas import (
    AssemblyResultSchema,
    PipelineValidationError,
)
from workflows.data_io_utils.schemas.pipelines import result_schema_for
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_single_analysis_results,
)
from workflows.flows.analysis.assembly.flows.import_pipeline_batch import (
    import_pipeline_batch,
)
from workflows.flows.analysis.assembly.tasks.process_import_results import (
    process_import_results,
)
from workflows.flows.analysis.assembly.tasks.validate_and_import import (
    clear_pipeline_downloads,
    validate_and_import_analyses,
)
from workflows.flows.analysis.assembly.utils.import_result import (
    ImportOutcome,
    ImportResult,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)

# ASA v6.1 results of ERZ857107
ASA_V6_1_FIXTURE = Path("/app/data/tests/assembly_v6_output/ERP106708/ERZ857107")

VALIDATE_AND_IMPORT = "workflows.flows.analysis.assembly.tasks.validate_and_import"


def make_analysis(study, sample, assembly, downloads=None) -> Analysis:
    analysis = Analysis.objects.create(
        study=study,
        sample=sample,
        ena_study=study.ena_study,
        assembly=assembly,
    )
    if downloads:
        analysis.downloads = downloads
        analysis.save()
    return analysis


def make_asa_results(base_path: Path, identifier: str) -> Path:
    """Copy the ASA v6.1 fixture to ``base_path/identifier``, renamed for ``identifier``."""
    results = base_path / identifier
    shutil.copytree(ASA_V6_1_FIXTURE, results)
    for path in list(results.rglob("ERZ857107*")):
        path.rename(path.with_name(path.name.replace("ERZ857107", identifier)))
    return results


@pytest.fixture
def analysis(raw_reads_mgnify_study, raw_reads_mgnify_sample, mgnify_assemblies):
    return make_analysis(
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample[0],
        mgnify_assemblies[0],
        downloads=[
            # From an earlier VIRify import: validate_and_import removes it first
            {"alias": "old_virify", "download_group": Analysis.VIRIFY},
            {"alias": "asa1", "download_group": "quality_control"},
        ],
    )


@pytest.fixture
def mock_schema():
    """A VIRify schema mock: has results, and they are valid."""
    with patch(f"{VALIDATE_AND_IMPORT}.result_schema_for") as mock_result_schema_for:
        schema = Mock()
        schema.pipeline_name = "VIRify"
        schema.has_results.return_value = True
        schema.validate_results.return_value = None
        mock_result_schema_for.return_value = schema
        yield schema


@pytest.fixture
def mock_importer():
    with patch(f"{VALIDATE_AND_IMPORT}.AssemblyResultImporter") as mock_importer_class:
        mock_importer_class.return_value.import_results.return_value = 10
        yield mock_importer_class.return_value


def test_unsupported_pipeline_type_raises_error():
    invalid_pipeline = Mock()
    invalid_pipeline.value = "invalid"

    with pytest.raises(ValueError, match="Unsupported pipeline type"):
        result_schema_for(invalid_pipeline)


@pytest.mark.django_db
class TestValidateAndImport:
    """
    Test validate_and_import, through the validate_and_import_analyses task
    (it needs the run context of the task for its logger).
    """

    def test_valid_results_are_imported(
        self, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        assert results == [
            ImportResult(
                analysis_id=analysis.id,
                outcome=ImportOutcome.IMPORTED,
                downloads_count=10,
            )
        ]
        identifier = analysis.assembly.first_accession
        mock_schema.validate_results.assert_called_once_with(tmp_path, identifier)
        mock_importer.import_results.assert_called_once_with(mock_schema, tmp_path)

    def test_no_results(
        self, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        mock_schema.has_results.return_value = False

        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        assert results[0].outcome == ImportOutcome.NO_RESULTS
        assert not results[0].failed
        mock_schema.validate_results.assert_not_called()
        mock_importer.import_results.assert_not_called()

    def test_results_not_valid(
        self, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        mock_schema.validate_results.side_effect = PipelineValidationError(
            "IPR pattern validation failed"
        )

        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        assert results[0].outcome == ImportOutcome.VALIDATION_FAILED
        assert results[0].failed
        assert results[0].error == "IPR pattern validation failed"
        assert results[0].downloads_count is None
        mock_importer.import_results.assert_not_called()

    def test_unexpected_error_in_validation(
        self, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        mock_schema.validate_results.side_effect = OSError("Disk gone")

        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        assert results[0].outcome == ImportOutcome.VALIDATION_FAILED
        assert results[0].error == "Unexpected error: Disk gone"
        mock_importer.import_results.assert_not_called()

    def test_unexpected_error_in_import(
        self, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        mock_importer.import_results.side_effect = RuntimeError(
            "Database connection lost"
        )

        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        assert results[0].outcome == ImportOutcome.IMPORT_FAILED
        assert results[0].failed
        assert results[0].error == "Unexpected error: Database connection lost"

    @pytest.mark.parametrize(
        "case", ["imported", "no_results", "not_valid", "import_error"]
    )
    def test_downloads_are_cleared_first(
        self, case, analysis, mock_schema, mock_importer, tmp_path, prefect_harness
    ):
        """An earlier import of the pipeline does not stay, whatever the outcome."""
        if case == "no_results":
            mock_schema.has_results.return_value = False
        elif case == "not_valid":
            mock_schema.validate_results.side_effect = PipelineValidationError("bad")
        elif case == "import_error":
            mock_importer.import_results.side_effect = RuntimeError("boom")

        validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
        )

        analysis.refresh_from_db()
        assert [d["alias"] for d in analysis.downloads] == ["asa1"]

    def test_mixed_results(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        mock_schema,
        mock_importer,
        tmp_path,
        prefect_harness,
    ):
        analyses = [
            make_analysis(
                raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
            )
            for _ in range(3)
        ]
        mock_schema.validate_results.side_effect = [
            None,
            PipelineValidationError("Invalid data in analysis 2"),
            None,
        ]

        results = validate_and_import_analyses(
            analyses, AssemblyAnalysisPipeline.MAP, tmp_path
        )

        assert [r.analysis_id for r in results] == [a.id for a in analyses]
        assert [r.outcome for r in results] == [
            ImportOutcome.IMPORTED,
            ImportOutcome.VALIDATION_FAILED,
            ImportOutcome.IMPORTED,
        ]
        assert "Invalid data" in results[1].error

    def test_failed_import_leaves_no_partial_annotations_or_downloads(
        self, analysis, mock_schema, tmp_path, prefect_harness
    ):
        """The import runs in one transaction: a failure rolls back what it saved."""

        def import_then_fail(importer, schema, base_path):
            importer.analysis.annotations["partial"] = ["saved before the error"]
            importer.analysis.downloads.append(
                {"alias": "new_virify", "download_group": Analysis.VIRIFY}
            )
            importer.analysis.save()
            raise RuntimeError("Error after a partial import")

        with patch.object(
            AssemblyResultImporter,
            "import_results",
            autospec=True,
            side_effect=import_then_fail,
        ):
            results = validate_and_import_analyses(
                [analysis], AssemblyAnalysisPipeline.VIRIFY, tmp_path
            )

        assert results[0].outcome == ImportOutcome.IMPORT_FAILED
        analysis.refresh_from_db()
        assert "partial" not in analysis.annotations
        # The earlier VIRify download was cleared before the import, and the new one rolled back
        assert [d["alias"] for d in analysis.downloads] == ["asa1"]

    def test_retry_after_validation_failure_imports_once(
        self, analysis, tmp_path, prefect_harness
    ):
        """
        Real ASA results: a first run fails validation, the data is fixed, and two
        more runs import the results without duplicate downloads.
        """
        identifier = analysis.assembly.first_accession
        results_dir = make_asa_results(tmp_path, identifier)
        qc_dir = results_dir / "qc"
        moved_qc_dir = tmp_path / "qc_moved_away"
        qc_dir.rename(moved_qc_dir)

        results = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.ASA, tmp_path
        )
        assert results[0].outcome == ImportOutcome.VALIDATION_FAILED

        # Data fixed
        moved_qc_dir.rename(qc_dir)
        first = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.ASA, tmp_path
        )
        second = validate_and_import_analyses(
            [analysis], AssemblyAnalysisPipeline.ASA, tmp_path
        )

        assert first[0].outcome == second[0].outcome == ImportOutcome.IMPORTED
        assert first[0].downloads_count == second[0].downloads_count > 0
        analysis.refresh_from_db()
        aliases = [d["alias"] for d in analysis.downloads]
        assert len(aliases) == len(set(aliases))
        # The download of another pipeline stays
        assert "old_virify" in aliases


@pytest.mark.django_db
class TestImportPipelineBatch:
    """Test the selection of import_pipeline_batch."""

    @patch(
        "workflows.flows.analysis.assembly.flows.import_pipeline_batch.process_import_results"
    )
    @patch(
        "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
    )
    def test_only_running_analyses_are_processed(
        self,
        mock_validate_and_import,
        mock_process_import_results,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
    ):
        """
        A re-run processes only the analyses of the last pipeline run (RUNNING): the ones
        already imported (COMPLETED), failed, or without results keep their status.
        """
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        statuses = [
            AssemblyAnalysisPipelineStatus.RUNNING,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.FAILED,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
        ]
        analyses = []
        for status in statuses:
            analysis = make_analysis(
                raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
            )
            AssemblyAnalysisBatchAnalysis.objects.create(
                batch=batch, analysis=analysis, virify_status=status
            )
            analyses.append(analysis)
        mock_validate_and_import.return_value = []

        import_pipeline_batch(batch.id, AssemblyAnalysisPipeline.VIRIFY)

        processed, pipeline, base_path = mock_validate_and_import.call_args.args
        assert [a.id for a in processed] == [analyses[0].id]
        assert pipeline == AssemblyAnalysisPipeline.VIRIFY
        assert base_path == tmp_path / "virify"
        mock_process_import_results.assert_called_once_with(
            batch.id, [], AssemblyAnalysisPipeline.VIRIFY
        )


@pytest.mark.django_db
class TestProcessImportResults:
    """Test the process_import_results task."""

    def test_empty_results_updates_counts(
        self,
        raw_reads_mgnify_study,
        tmp_path,
        prefect_harness,
    ):
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        process_import_results(batch.id, [], AssemblyAnalysisPipeline.ASA)

        batch.refresh_from_db()
        assert batch.pipeline_status_counts.asa.completed == 0
        assert not batch.error_log

    def test_all_imported_no_status_changes(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        analysis = make_analysis(
            raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
        )
        batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        results = [
            ImportResult(
                analysis_id=analysis.id,
                outcome=ImportOutcome.IMPORTED,
                downloads_count=10,
            )
        ]

        process_import_results(batch.id, results, AssemblyAnalysisPipeline.ASA)

        batch_analysis.refresh_from_db()
        assert batch_analysis.asa_status == AssemblyAnalysisPipelineStatus.COMPLETED
        analysis.refresh_from_db()
        assert not analysis.status.get(
            Analysis.AnalysisStates.ANALYSIS_QC_FAILED, False
        )
        batch.refresh_from_db()
        assert batch.pipeline_status_counts.asa.completed == 1

    def test_no_results_sets_status_only(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """NO_RESULTS is not a failure: no QC flag, no error log."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        analysis = make_analysis(
            raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
        )
        batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        results = [
            ImportResult(analysis_id=analysis.id, outcome=ImportOutcome.NO_RESULTS)
        ]

        process_import_results(batch.id, results, AssemblyAnalysisPipeline.VIRIFY)

        batch_analysis.refresh_from_db()
        assert batch_analysis.virify_status == AssemblyAnalysisPipelineStatus.NO_RESULTS
        analysis.refresh_from_db()
        assert not analysis.status.get(
            Analysis.AnalysisStates.ANALYSIS_QC_FAILED, False
        )
        batch.refresh_from_db()
        assert not batch.error_log
        assert batch.pipeline_status_counts.virify.no_results == 1

    def test_failed_results_update_statuses_in_bulk(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        analyses = []
        batch_analyses = []
        for i in range(2):
            analysis = make_analysis(
                raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
            )
            batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
                batch=batch,
                analysis=analysis,
                virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
            )
            analyses.append(analysis)
            batch_analyses.append(batch_analysis)

        results = [
            ImportResult(
                analysis_id=analyses[i].id,
                outcome=ImportOutcome.VALIDATION_FAILED,
                error=f"Validation error {i + 1}",
            )
            for i in range(2)
        ]

        with pytest.raises(RuntimeError, match="results failed"):
            process_import_results.with_options(retries=0)(
                batch.id,
                results,
                AssemblyAnalysisPipeline.VIRIFY,
            )

        for batch_analysis in batch_analyses:
            batch_analysis.refresh_from_db()
            assert batch_analysis.virify_status == AssemblyAnalysisPipelineStatus.FAILED

        for i, analysis in enumerate(analyses):
            analysis.refresh_from_db()
            assert analysis.status[Analysis.AnalysisStates.ANALYSIS_QC_FAILED] is True
            assert (
                f"Validation error {i + 1}"
                in analysis.status[
                    f"{Analysis.AnalysisStates.ANALYSIS_QC_FAILED}_reason"
                ]
            )

        batch.refresh_from_db()
        assert batch.pipeline_status_counts.virify.failed == 2

    def test_mixed_results_only_failures_marked(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        analyses = []
        batch_analyses = []
        for i in range(3):
            analysis = make_analysis(
                raw_reads_mgnify_study, raw_reads_mgnify_sample[0], mgnify_assemblies[0]
            )
            batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
                batch=batch,
                analysis=analysis,
                map_status=AssemblyAnalysisPipelineStatus.COMPLETED,
            )
            analyses.append(analysis)
            batch_analyses.append(batch_analysis)

        results = [
            ImportResult(
                analysis_id=analyses[0].id,
                outcome=ImportOutcome.IMPORTED,
                downloads_count=5,
            ),
            ImportResult(
                analysis_id=analyses[1].id,
                outcome=ImportOutcome.VALIDATION_FAILED,
                error="Schema validation failed",
            ),
            ImportResult(
                analysis_id=analyses[2].id,
                outcome=ImportOutcome.IMPORTED,
                downloads_count=7,
            ),
        ]

        with pytest.raises(RuntimeError, match="results failed"):
            process_import_results.with_options(retries=0)(
                batch.id, results, AssemblyAnalysisPipeline.MAP
            )

        expected = [
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.FAILED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
        ]
        for batch_analysis, status in zip(batch_analyses, expected):
            batch_analysis.refresh_from_db()
            assert batch_analysis.map_status == status

        qc_failed = []
        for analysis in analyses:
            analysis.refresh_from_db()
            qc_failed.append(
                analysis.status.get(Analysis.AnalysisStates.ANALYSIS_QC_FAILED, False)
            )
        assert qc_failed == [False, True, False]


@pytest.mark.django_db
class TestErrorMessageDistinction:
    """Test distinction between validation and import errors."""

    def test_validation_error_prefix(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """Test that validation errors are prefixed correctly."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )
        AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        # Validation failure
        results = [
            ImportResult(
                analysis_id=analysis.id,
                outcome=ImportOutcome.VALIDATION_FAILED,
                error="Missing required file",
            )
        ]

        with pytest.raises(RuntimeError, match="results failed"):
            process_import_results.with_options(retries=0)(
                batch.id, results, AssemblyAnalysisPipeline.VIRIFY
            )

        analysis.refresh_from_db()
        reason = analysis.status.get(
            f"{Analysis.AnalysisStates.ANALYSIS_QC_FAILED}_reason"
        )
        assert reason == "VIRIFY Validation error: Missing required file"

    def test_import_error_prefix(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """Test that import errors are prefixed correctly."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )
        AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            map_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        # Import failure
        results = [
            ImportResult(
                analysis_id=analysis.id,
                outcome=ImportOutcome.IMPORT_FAILED,
                error="Database constraint violation",
            )
        ]

        with pytest.raises(RuntimeError, match="results failed"):
            process_import_results.with_options(retries=0)(
                batch.id,
                results,
                AssemblyAnalysisPipeline.MAP,
            )

        analysis.refresh_from_db()
        reason = analysis.status.get(
            f"{Analysis.AnalysisStates.ANALYSIS_QC_FAILED}_reason"
        )
        assert reason == "MAP Import error: Database constraint violation"


@pytest.mark.django_db
class TestErrorLogField:
    """Test error_log JSONField and log_error method."""

    def test_log_error_creates_entry(
        self,
        raw_reads_mgnify_study,
        tmp_path,
    ):
        """Test that log_error creates a properly formatted entry."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        batch.log_error(
            pipeline_type=AssemblyAnalysisPipeline.ASA,
            error_type="validation",
            message="Test error message",
            analysis_id=123,
        )

        assert len(batch.error_log) == 1
        entry = batch.error_log[0]
        assert entry["pipeline"] == "asa"
        assert entry["error_type"] == "validation"
        assert entry["message"] == "Test error message"
        assert entry["analysis_id"] == 123
        assert "timestamp" in entry

    def test_log_error_truncates_long_messages(
        self,
        raw_reads_mgnify_study,
        tmp_path,
    ):
        """Test that long error messages are truncated."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        long_message = "x" * 600
        batch.log_error(
            pipeline_type=AssemblyAnalysisPipeline.VIRIFY,
            error_type="import",
            message=long_message,
        )

        entry = batch.error_log[0]
        assert len(entry["message"]) == 503  # 500 + "..."
        assert entry["message"].endswith("...")

    def test_log_error_limits_to_100_entries(
        self,
        raw_reads_mgnify_study,
        tmp_path,
    ):
        """Test that error_log is capped at 100 entries."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )

        # Add 105 errors
        for i in range(105):
            batch.log_error(
                pipeline_type=AssemblyAnalysisPipeline.MAP,
                error_type="test",
                message=f"Error {i}",
                save=False,
            )
        batch.save()

        batch.refresh_from_db()
        assert len(batch.error_log) == 100
        # Should keep the last 100
        assert batch.error_log[0]["message"] == "Error 5"
        assert batch.error_log[-1]["message"] == "Error 104"

    def test_error_log_integrated_in_process_import_results(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """Test that process_import_results logs errors to error_log."""
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path),
            batch_type="assembly_analysis",
        )
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )
        AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        results = [
            ImportResult(
                analysis_id=analysis.id,
                outcome=ImportOutcome.VALIDATION_FAILED,
                error="Validation failed",
            )
        ]

        with pytest.raises(RuntimeError, match="results failed"):
            process_import_results.with_options(retries=0)(
                batch.id,
                results,
                AssemblyAnalysisPipeline.ASA,
            )

        batch.refresh_from_db()
        assert len(batch.error_log) == 1
        assert batch.error_log[0]["pipeline"] == "asa"
        assert batch.error_log[0]["error_type"] == "validation"
        assert batch.error_log[0]["message"] == "Validation failed"
        assert batch.error_log[0]["analysis_id"] == analysis.id


@pytest.mark.django_db
class TestIdempotentImports:
    """Test idempotent import functionality via clear_pipeline_downloads."""

    def test_clear_asa_downloads(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
    ):
        """Test that ASA downloads are cleared correctly."""
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )

        # Add some ASA downloads
        analysis.downloads = [
            {"alias": "qc1", "download_group": "quality_control"},
            {"alias": "tax1", "download_group": Analysis.TAXONOMIES},
            {
                "alias": "func1",
                "download_group": f"{Analysis.FUNCTIONAL_ANNOTATION}.interpro",
            },
            {
                "alias": "path1",
                "download_group": f"{Analysis.PATHWAYS_AND_SYSTEMS}.antismash",
            },
            {
                "alias": "virify1",
                "download_group": Analysis.VIRIFY,
            },  # Should NOT be cleared
        ]
        analysis.save()

        clear_pipeline_downloads(analysis, AssemblyAnalysisPipeline.ASA)

        analysis.refresh_from_db()
        # Only VIRify download should remain
        assert len(analysis.downloads) == 1
        assert analysis.downloads[0]["alias"] == "virify1"

    def test_clear_virify_downloads(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
    ):
        """Test that VIRify downloads are cleared correctly."""
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )

        analysis.downloads = [
            {"alias": "virify1", "download_group": "virify"},
            {
                "alias": "asa1",
                "download_group": "quality_control",
            },  # Should NOT be cleared
        ]
        analysis.save()

        clear_pipeline_downloads(analysis, AssemblyAnalysisPipeline.VIRIFY)

        analysis.refresh_from_db()
        assert len(analysis.downloads) == 1
        assert analysis.downloads[0]["alias"] == "asa1"

    def test_clear_map_downloads(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
    ):
        """Test that MAP downloads are cleared correctly."""
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )

        analysis.downloads = [
            {"alias": "map1", "download_group": Analysis.MAP},
            {"alias": "asa1", "download_group": "taxonomy"},  # Should NOT be cleared
        ]
        analysis.save()

        clear_pipeline_downloads(analysis, AssemblyAnalysisPipeline.MAP)

        analysis.refresh_from_db()
        assert len(analysis.downloads) == 1
        assert analysis.downloads[0]["alias"] == "asa1"

    def test_clear_downloads_no_matching_downloads(
        self, raw_reads_mgnify_study, raw_reads_mgnify_sample, mgnify_assemblies
    ):
        """Test that clearing with no matching downloads doesn't save."""

        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )

        analysis.downloads = [
            {"alias": "other1", "download_group": "something_else"},
        ]
        analysis.save()
        original_updated = analysis.updated_at

        clear_pipeline_downloads(analysis, AssemblyAnalysisPipeline.ASA)

        analysis.refresh_from_db()
        # No save should have occurred
        assert analysis.updated_at == original_updated
        assert len(analysis.downloads) == 1

    def test_clear_downloads_logs_removal_count(
        self, raw_reads_mgnify_study, raw_reads_mgnify_sample, mgnify_assemblies, caplog
    ):
        """Test that clearing logs the number of removed downloads."""
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
        )

        analysis.downloads = [
            {"alias": "qc1", "download_group": "quality_control"},
            {"alias": "qc2", "download_group": "quality_control"},
            {"alias": "tax1", "download_group": "taxonomy"},
        ]
        analysis.save()

        clear_pipeline_downloads(analysis, AssemblyAnalysisPipeline.ASA)

        assert (
            f"Cleared 3 existing ASA downloads from {analysis.accession} for idempotent retry"
            in caplog.text
        )

    @patch(
        "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
    )
    def test_download_paths_no_duplicate_identifier(
        self,
        mock_run_deployment,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
        prefect_harness,
    ):
        """Test that download paths don't contain duplicate assembly identifiers."""
        # Mock run_deployment to prevent actual deployment execution
        mock_run_deployment.return_value = Mock(id="mock-flow-run-id")

        assembly_id = mgnify_assemblies[0].first_accession

        # Create batch and analysis
        batch = AssemblyAnalysisBatch.objects.create(
            study=raw_reads_mgnify_study,
            workspace_dir=str(tmp_path / "workspace"),
            batch_type="assembly_analysis",
        )
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[0],
            pipeline_version=Analysis.PipelineVersions.v6,
            experiment_type=Analysis.ExperimentTypes.ASSEMBLY,
        )
        batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

        # Create valid ASA results in the batch workspace (the import validated them)
        asa_workspace = tmp_path / "workspace" / "asa"
        shutil.copytree(ASA_V6_1_FIXTURE, asa_workspace / assembly_id)
        for path in list((asa_workspace / assembly_id).rglob("ERZ857107*")):
            path.rename(path.with_name(path.name.replace("ERZ857107", assembly_id)))

        # Mock get_pipeline_workspace
        batch.get_pipeline_workspace = lambda pipeline: asa_workspace

        # Copy results using actual function
        target_root = tmp_path / "ftp"
        result = copy_single_analysis_results(
            analysis=analysis,
            batch_analysis_job=batch_analysis,
            batch=batch,
            destination_root=target_root,
        )

        # ASA results are copied once per mapped top-level schema directory
        # (the fixture has all of them, also the optional rnas/)
        assert mock_run_deployment.call_count == len(AssemblyResultSchema().directories)

        assert result.success is True
        destination_folder = str(result.destination_folder)

        # Verify no duplicate assembly identifier in the published destination path
        assert f"/{assembly_id}/{assembly_id}/" not in destination_folder

        # Verify V6/assembly is in the path
        assert "/V6/assembly" in destination_folder

        # Verify the expected path structure
        study_accession = raw_reads_mgnify_study.first_accession
        expected_base = (
            target_root
            / accession_prefix_separated_dir_path(study_accession, -3)
            / accession_prefix_separated_dir_path(assembly_id, -3)
            / "V6"
            / "assembly"
        )
        assert result.destination_folder == expected_base
        assert f"/{assembly_id}/{assembly_id}/" not in str(expected_base)
