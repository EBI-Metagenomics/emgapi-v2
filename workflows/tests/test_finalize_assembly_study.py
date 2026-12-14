from unittest.mock import MagicMock, patch

import pytest

from analyses.models import Analysis
from workflows.flows.analysis import AnalysisType
from workflows.flows.analysis.assembly.flows.finalize_assembly_study import (
    finalize_assembly_study,
)
from workflows.models import AssemblyAnalysisBatch


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_all_complete(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    assembly_analysis,
    batch,
    prefect_harness,
):
    study = assembly_analysis.study
    assembly_analysis.pipeline_version = Analysis.PipelineVersions.v6_1
    assembly_analysis.save()
    batch.study = study
    batch.save()
    batch.analyses.add(assembly_analysis)

    # Setup mock flow runs to be NOT running
    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False
    mock_load_flow_run.return_value = mock_flow_run

    # Execute flow
    finalize_assembly_study(study.accession)

    # Verify all tasks were called, for the version of the batch analysis
    mock_merge.assert_called_once_with(
        study.accession, cleanup_partials=True, pipeline_version="v6.1"
    )
    mock_add.assert_called_once_with(study.accession, pipeline_version="v6.1")
    mock_copy.assert_called_once_with(
        study.accession,
        analysis_type=AnalysisType.ASSEMBLY,
        pipeline_version="v6.1",
    )


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_batches_without_analyses_skip_summaries(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    raw_reads_mgnify_study,
    batch,
    prefect_harness,
):
    """No analyses in the batches: no study summaries, but the study features are updated."""
    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False
    mock_load_flow_run.return_value = mock_flow_run
    raw_reads_mgnify_study.features.has_v6_analyses = True
    raw_reads_mgnify_study.save()

    finalize_assembly_study(raw_reads_mgnify_study.accession)

    mock_merge.assert_not_called()
    mock_add.assert_not_called()
    mock_copy.assert_not_called()
    raw_reads_mgnify_study.refresh_from_db()
    assert raw_reads_mgnify_study.features.has_v6_analyses is False


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_still_running(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    raw_reads_mgnify_study,
    batch,
    prefect_harness,
):
    # Set pipeline version to v6 to match the filter in the flow
    batch.pipeline_versions = [Analysis.PipelineVersions.v6]
    batch.save()

    # Setup mock flow runs: one is still running
    mock_running_flow = MagicMock()
    mock_running_flow.is_running.return_value = True

    mock_finished_flow = MagicMock()
    mock_finished_flow.is_running.return_value = False

    # Let's say flow "1" (asa) is running
    def side_effect(flow_id):
        print(flow_id)
        if flow_id == "1":
            return mock_running_flow
        return mock_finished_flow

    mock_load_flow_run.side_effect = side_effect

    # Execute flow
    finalize_assembly_study(raw_reads_mgnify_study.accession)

    # Verify tasks were NOT called
    mock_merge.assert_not_called()
    mock_add.assert_not_called()
    mock_copy.assert_not_called()


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_invalid_flow_ids(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    raw_reads_mgnify_study,
    prefect_harness,
):
    # Batch with some None and invalid flow IDs
    AssemblyAnalysisBatch.objects.create(
        study=raw_reads_mgnify_study,
        asa_flow_run_id=None,
        virify_flow_run_id="invalid",
        map_flow_run_id="123",
        pipeline_versions=[Analysis.PipelineVersions.v6],
    )

    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False

    def side_effect(flow_id):
        if flow_id == "invalid":
            raise ValueError("Not an integer")
        return mock_flow_run

    mock_load_flow_run.side_effect = side_effect

    # Execute flow - should not crash and should proceed if "123" is not running
    finalize_assembly_study(raw_reads_mgnify_study.accession)

    # The flow finalizes because none are "running" (None/invalid are skipped)
    mock_logger.return_value.info.assert_any_call(
        f"Finalization complete for study {raw_reads_mgnify_study.accession}"
    )


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_features_update(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    assembly_analysis,
    batch,
    prefect_harness,
):
    # Mock all complete
    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False
    mock_load_flow_run.return_value = mock_flow_run

    study = assembly_analysis.study
    batch.study = study
    batch.pipeline_versions = [Analysis.PipelineVersions.v6]
    batch.save()
    # The finalization flow needs at least one v6 analysis to be ready (which is imported through the generated field
    # is ready)
    analysis = study.analyses.first()
    analysis.pipeline_version = "V6.99"
    analysis.status[Analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED] = True
    analysis.save()

    finalize_assembly_study(study.accession)

    study.refresh_from_db()
    assert study.features.has_v6_analyses is True
    assert study.features.pipeline_versions == ["V6.99"]
    assert study.features.experiment_types == [analysis.experiment_type]

    # Now test with no ready v6 analyses
    Analysis.objects.filter(study=study, pipeline_version="V6.99").delete()

    finalize_assembly_study(study.accession)
    study.refresh_from_db()
    assert study.features.has_v6_analyses is False
    assert study.features.pipeline_versions == []
    assert study.features.experiment_types == []


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_v6_1_analyses_are_v6_family(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    assembly_analysis,
    prefect_harness,
):
    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False
    mock_load_flow_run.return_value = mock_flow_run

    study = assembly_analysis.study
    Analysis.objects.filter(study=study).update(
        pipeline_version=Analysis.PipelineVersions.v6_1
    )
    analysis = study.analyses.first()
    analysis.status[Analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED] = True
    analysis.save()

    finalize_assembly_study(study.accession)

    study.refresh_from_db()
    assert study.features.has_v6_analyses is True


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_waits_for_batches_with_pipeline_versions_dict(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    raw_reads_mgnify_study,
    batch,
    prefect_harness,
):
    # In production, set_pipeline_version stores a dict of git revisions, not analysis versions
    batch.pipeline_versions = {"asa": "v6.1.0"}
    batch.save()

    mock_running_flow = MagicMock()
    mock_running_flow.is_running.return_value = True
    mock_load_flow_run.return_value = mock_running_flow

    finalize_assembly_study(raw_reads_mgnify_study.accession)

    mock_merge.assert_not_called()


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.get_run_logger")
@patch("workflows.flows.analysis.assembly.flows.finalize_assembly_study.load_flow_run")
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.merge_assembly_study_summaries"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.add_assembly_study_summaries_to_downloads"
)
@patch(
    "workflows.flows.analysis.assembly.flows.finalize_assembly_study.copy_v6_study_summaries"
)
def test_finalize_assembly_study_merges_each_batch_version(
    mock_copy,
    mock_add,
    mock_merge,
    mock_load_flow_run,
    mock_logger,
    assembly_analysis,
    prefect_harness,
    tmp_path,
):
    """
    A study with a v6 batch (from before the v6.1 upgrade) and a v6.1 batch:
    each version is merged and published in its own directory.
    Here all the v6.1 ASA analyses failed, so only v6 has summaries to publish.
    """
    mock_flow_run = MagicMock()
    mock_flow_run.is_running.return_value = False
    mock_load_flow_run.return_value = mock_flow_run

    study = assembly_analysis.study
    study.results_dir = str(tmp_path)
    study.save()
    v6_study_dir = tmp_path / "asa_v6"
    v6_study_dir.mkdir()
    (v6_study_dir / f"{study.first_accession}_ko_study_summary.tsv").write_text(
        "data\n"
    )
    v6_analysis = assembly_analysis
    v6_analysis.pipeline_version = Analysis.PipelineVersions.v6
    v6_analysis.save()
    v6_1_analysis = Analysis.objects.create(
        study=study,
        ena_study=study.ena_study,
        sample=v6_analysis.sample,
        assembly=v6_analysis.assembly,
        experiment_type=Analysis.ExperimentTypes.ASSEMBLY,
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )
    for analysis in (v6_1_analysis, v6_analysis):
        batch = AssemblyAnalysisBatch.objects.create(study=study)
        batch.analyses.add(analysis)

    # No v6.1 summaries, so no download is added for v6.1
    mock_add.side_effect = lambda accession, pipeline_version: (
        1 if pipeline_version == "v6" else 0
    )

    finalize_assembly_study(study.accession)

    assert [c.kwargs["pipeline_version"] for c in mock_merge.call_args_list] == [
        "v6",
        "v6.1",
    ]
    assert [c.kwargs["pipeline_version"] for c in mock_add.call_args_list] == [
        "v6",
        "v6.1",
    ]
    mock_copy.assert_called_once_with(
        study.accession,
        analysis_type=AnalysisType.ASSEMBLY,
        pipeline_version="v6",
    )
