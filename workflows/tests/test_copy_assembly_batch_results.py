from unittest.mock import patch

import pytest

from activate_django_first import EMG_CONFIG

from analyses.models import Analysis
from workflows.data_io_utils.file_rules.common_rules import DirectoryExistsRule
from workflows.data_io_utils.filenames import accession_prefix_separated_dir_path
from workflows.data_io_utils.schemas.base import PipelineDirectorySchema
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    BatchCopyResult,
    copy_assembly_batch_results_to_destination_folder,
    copy_schema_directory,
)
from workflows.flows.analysis.assembly.flows.sync_assembly_batch_results import (
    copy_assembly_batch_results as sync_assembly_batch_results,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipelineStatus,
)


def _validate_and_copy_schema_directory(
    directory_schema: PipelineDirectorySchema, source_base, destination_base, timeout
):
    """Validate the directory schema in source_base, then copy it, like the copy flows do."""
    _, errors = directory_schema.validate_directory(source_base, "ERZ1")
    assert errors == []
    return copy_schema_directory(
        directory_schema=directory_schema,
        source_base=source_base,
        destination_base=destination_base,
        timeout=timeout,
    )


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_uses_external_folder_name(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    source_base = tmp_path / "source"
    destination_base = tmp_path / "destination"
    (source_base / "pipeline-folder").mkdir(parents=True)

    errors = _validate_and_copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="pipeline-folder",
            external_folder_name="external-folder/gff",
            validation_rules=[DirectoryExistsRule],
        ),
        source_base=source_base,
        destination_base=destination_base,
        timeout=30,
    )

    assert errors == []
    assert mock_run_deployment.call_count == 1
    assert mock_run_deployment.call_args.kwargs["parameters"]["target"] == str(
        destination_base / "external-folder/gff"
    )


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_stops_at_external_folder_name(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    source_base = tmp_path / "source"
    destination_base = tmp_path / "destination"
    (source_base / "parent" / "child").mkdir(parents=True)

    errors = _validate_and_copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="parent",
            external_folder_name="external-parent",
            validation_rules=[DirectoryExistsRule],
            subdirectories=[
                PipelineDirectorySchema(
                    folder_name="child",
                    external_folder_name="external-child",
                    validation_rules=[DirectoryExistsRule],
                )
            ],
        ),
        source_base=source_base,
        destination_base=destination_base,
        timeout=30,
    )

    assert errors == []
    assert mock_run_deployment.call_count == 1
    assert mock_run_deployment.call_args.kwargs["parameters"]["target"] == str(
        destination_base / "external-parent"
    )


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_skips_unmapped_container(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    source_base = tmp_path / "source"
    destination_base = tmp_path / "destination"
    (source_base / "parent" / "child").mkdir(parents=True)

    errors = _validate_and_copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="parent",
            validation_rules=[DirectoryExistsRule],
            subdirectories=[
                PipelineDirectorySchema(
                    folder_name="child",
                    external_folder_name="external-child",
                    validation_rules=[DirectoryExistsRule],
                )
            ],
        ),
        source_base=source_base,
        destination_base=destination_base,
        timeout=30,
    )

    assert errors == []
    assert mock_run_deployment.call_count == 1
    assert (
        mock_run_deployment.call_args.kwargs["parameters"]["source"]
        == str(source_base / "parent" / "child") + "/"
    )
    assert mock_run_deployment.call_args.kwargs["parameters"]["target"] == str(
        destination_base / "external-child"
    )


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_skips_missing_optional_directory(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    # E.g. rnas/ when the assembly analysis pipeline finds no RNA, or in v6 results.
    # Validation accepts the absent optional directory, and the copy skips it.
    source_base = tmp_path / "source"
    source_base.mkdir()

    errors = _validate_and_copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="rnas",
            external_folder_name="rnas",
        ),
        source_base=source_base,
        destination_base=tmp_path / "destination",
        timeout=30,
    )

    assert errors == []
    mock_run_deployment.assert_not_called()


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_copies_present_optional_directory(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    source_base = tmp_path / "source"
    destination_base = tmp_path / "destination"
    (source_base / "rnas").mkdir(parents=True)

    errors = _validate_and_copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="rnas",
            external_folder_name="rnas",
        ),
        source_base=source_base,
        destination_base=destination_base,
        timeout=30,
    )

    assert errors == []
    assert mock_run_deployment.call_count == 1
    assert mock_run_deployment.call_args.kwargs["parameters"]["target"] == str(
        destination_base / "rnas"
    )


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_fails_for_missing_required_directory(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    """The copy does not validate, but a missing required directory fails it (cheap guard)."""
    source_base = tmp_path / "source"
    source_base.mkdir()

    errors = copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="qc",
            external_folder_name="qc",
            validation_rules=[DirectoryExistsRule],
        ),
        source_base=source_base,
        destination_base=tmp_path / "destination",
        timeout=30,
    )

    assert len(errors) == 1
    assert errors[0].source == source_base / "qc"
    assert "Required directory" in errors[0].message
    mock_run_deployment.assert_not_called()


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_schema_directory_without_validation_skips_missing_optional_directory(
    mock_run_deployment,
    tmp_path,
    prefect_harness,
):
    source_base = tmp_path / "source"
    source_base.mkdir()

    errors = copy_schema_directory(
        directory_schema=PipelineDirectorySchema(
            folder_name="rnas", external_folder_name="rnas"
        ),
        source_base=source_base,
        destination_base=tmp_path / "destination",
        timeout=30,
    )

    assert errors == []
    mock_run_deployment.assert_not_called()


@pytest.mark.django_db
@pytest.mark.parametrize(
    "asa, virify, map_, published",
    [
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            True,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            True,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
            True,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
            True,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.PENDING,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.RUNNING,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.RUNNING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.FAILED,
            AssemblyAnalysisPipelineStatus.PENDING,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.PENDING,
            AssemblyAnalysisPipelineStatus.PENDING,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.FAILED,
            AssemblyAnalysisPipelineStatus.PENDING,
            False,
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.FAILED,
            False,
        ),
    ],
)
def test_publishable_batch_analyses(
    asa,
    virify,
    map_,
    published,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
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
    batch_analysis = AssemblyAnalysisBatchAnalysis.objects.create(
        batch=batch,
        analysis=analysis,
        asa_status=asa,
        virify_status=virify,
        map_status=map_,
    )

    assert (batch_analysis in batch.publishable_batch_analyses()) is published


@pytest.mark.django_db
class TestCopyAssemblyBatchResults:
    @pytest.fixture
    def setup_batch_and_analysis(
        self,
        raw_reads_mgnify_study,
        raw_reads_mgnify_sample,
        mgnify_assemblies,
        tmp_path,
    ):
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
            pipeline_version="6.0",
        )
        batch_analysis_relation = AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )
        return batch, analysis, batch_analysis_relation

    @pytest.mark.parametrize(
        "statuses",
        [
            {"asa_status": AssemblyAnalysisPipelineStatus.FAILED},
            {"asa_status": AssemblyAnalysisPipelineStatus.PENDING},
            {"virify_status": AssemblyAnalysisPipelineStatus.FAILED},
            {
                "virify_status": AssemblyAnalysisPipelineStatus.COMPLETED,
                "map_status": AssemblyAnalysisPipelineStatus.FAILED,
            },
        ],
    )
    @patch(
        "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.copy_single_analysis_results"
    )
    def test_analysis_that_is_not_published_is_not_copied(
        self,
        mock_copy_single,
        statuses,
        setup_batch_and_analysis,
        prefect_harness,
        tmp_path,
    ):
        """ASA not completed, or a failed pipeline: nothing of the analysis is copied, not even ASA."""
        batch, analysis, batch_analysis_relation = setup_batch_and_analysis
        for field, status in statuses.items():
            setattr(batch_analysis_relation, field, status)
        batch_analysis_relation.save()

        (result,) = copy_assembly_batch_results_to_destination_folder(
            batch.id,
            destination_root=tmp_path / "ftp",
        )

        mock_copy_single.assert_not_called()
        assert result.success is False
        assert result.destination_folder is None
        assert "is not published" in result.errors[0].message
        analysis.refresh_from_db()
        assert not analysis.status[
            Analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED
        ]

    @patch(
        "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.copy_single_analysis_results"
    )
    def test_analysis_without_virify_results_is_copied(
        self,
        mock_copy_single,
        setup_batch_and_analysis,
        prefect_harness,
        tmp_path,
    ):
        batch, analysis, batch_analysis_relation = setup_batch_and_analysis
        batch_analysis_relation.virify_status = (
            AssemblyAnalysisPipelineStatus.NO_RESULTS
        )
        batch_analysis_relation.map_status = AssemblyAnalysisPipelineStatus.COMPLETED
        batch_analysis_relation.save()
        copy_result = BatchCopyResult(
            analysis_id=analysis.id,
            destination_folder=tmp_path / "ftp" / "analysis",
            success=True,
        )
        mock_copy_single.return_value = copy_result

        results = copy_assembly_batch_results_to_destination_folder(
            batch.id,
            destination_root=tmp_path / "ftp",
        )

        assert results == [copy_result]
        mock_copy_single.assert_called_once()

    @patch(
        "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.copy_single_analysis_results"
    )
    def test_copy_success_returns_result(
        self,
        mock_copy_single,
        setup_batch_and_analysis,
        prefect_harness,
        tmp_path,
    ):
        """Test that successful copies are returned without updating analysis status."""
        batch, analysis, batch_analysis_relation = setup_batch_and_analysis
        batch_analysis_relation.virify_status = AssemblyAnalysisPipelineStatus.COMPLETED
        batch_analysis_relation.map_status = AssemblyAnalysisPipelineStatus.COMPLETED
        batch_analysis_relation.save()

        analysis.status[Analysis.AnalysisStates.ANALYSIS_QC_FAILED] = True
        analysis.status[Analysis.AnalysisStates.ANALYSIS_BLOCKED] = True
        analysis.save()

        copy_result = BatchCopyResult(
            analysis_id=analysis.id,
            destination_folder=tmp_path / "ftp" / "analysis",
            success=True,
        )
        mock_copy_single.return_value = copy_result

        results = copy_assembly_batch_results_to_destination_folder(
            batch.id,
            destination_root=tmp_path / "ftp",
        )

        analysis.refresh_from_db()
        assert results == [copy_result]
        assert analysis.status[Analysis.AnalysisStates.ANALYSIS_QC_FAILED] is True
        assert analysis.status[Analysis.AnalysisStates.ANALYSIS_BLOCKED] is True

        mock_copy_single.assert_called_once()
        assert mock_copy_single.call_args.kwargs["destination_root"] == tmp_path / "ftp"
        assert (
            mock_copy_single.call_args.kwargs["batch_analysis_job"].virify_status
            == AssemblyAnalysisPipelineStatus.COMPLETED
        )
        assert (
            mock_copy_single.call_args.kwargs["batch_analysis_job"].map_status
            == AssemblyAnalysisPipelineStatus.COMPLETED
        )

    @patch(
        "workflows.flows.analysis.assembly.flows.sync_assembly_batch_results.update_results_dirs_from_copy_results"
    )
    @patch(
        "workflows.flows.analysis.assembly.flows.sync_assembly_batch_results.update_analysis_statuses_from_copy_results"
    )
    @patch(
        "workflows.flows.analysis.assembly.flows.sync_assembly_batch_results.update_external_results_dirs_from_copy_results"
    )
    @patch(
        "workflows.flows.analysis.assembly.flows.sync_assembly_batch_results.copy_assembly_batch_results_to_destination_folder"
    )
    def test_sync_assembly_batch_results_returns_copy_results(
        self,
        mock_copy_batch_results,
        mock_update_external_results_dirs,
        mock_update_analysis_statuses,
        mock_update_results_dirs,
        setup_batch_and_analysis,
        prefect_harness,
        tmp_path,
    ):
        batch, analysis, _batch_analysis_relation = setup_batch_and_analysis
        external_copy_result = BatchCopyResult(
            analysis_id=analysis.id,
            destination_folder=tmp_path / "ftp" / "analysis",
            success=True,
        )
        nfs_copy_result = BatchCopyResult(
            analysis_id=analysis.id,
            destination_folder=tmp_path / "workspace" / "results" / "analysis",
            success=True,
        )
        mock_copy_batch_results.side_effect = [
            [external_copy_result],
            [nfs_copy_result],
        ]

        result = sync_assembly_batch_results(batch.id)

        expected_external_results_root = (
            EMG_CONFIG.slurm.private_results_dir
            if batch.study.is_private
            else EMG_CONFIG.slurm.ftp_results_dir
        )
        assert result.external_copy_results == [external_copy_result]
        assert result.nfs_copy_results == [nfs_copy_result]
        assert mock_copy_batch_results.call_count == 2
        assert mock_copy_batch_results.call_args_list[0].kwargs["destination_root"] == (
            expected_external_results_root
        )
        assert mock_copy_batch_results.call_args_list[1].kwargs["destination_root"] == (
            tmp_path / "results"
        )
        expected_study_prefix = accession_prefix_separated_dir_path(
            batch.study.first_accession, -3
        )
        mock_update_external_results_dirs.assert_called_once_with(
            [external_copy_result],
            study_prefix=expected_study_prefix,
        )
        mock_update_analysis_statuses.assert_called_once_with([external_copy_result])
        mock_update_results_dirs.assert_called_once_with(
            [nfs_copy_result],
            study_results_dir=tmp_path / "results" / expected_study_prefix,
        )
