import pytest

import analyses.models
import workflows.models
from workflows.models import (
    AssemblyAnalysisBatchStatusCounts,
    AssemblyAnalysisPipeline,
    PipelineStatusCounts,
)


def test_pipeline_status_counts_is_running_true():
    """Test that is_running returns True when there are running analyses."""
    counts = PipelineStatusCounts(running=3)
    assert counts.is_running is True


def test_pipeline_status_counts_is_running_false():
    """Test that is_running returns False when no analyses are running."""
    counts = PipelineStatusCounts(running=0, completed=5)
    assert counts.is_running is False


def test_batch_status_counts_is_any_running_true():
    """Test that is_any_running returns True when at least one pipeline has running analyses."""
    status = AssemblyAnalysisBatchStatusCounts(
        asa=PipelineStatusCounts(running=1),
    )
    assert status.is_any_running is True


def test_batch_status_counts_is_any_running_false():
    """Test that is_any_running returns False when all pipelines are completed."""
    status = AssemblyAnalysisBatchStatusCounts(
        asa=PipelineStatusCounts(completed=5),
        virify=PipelineStatusCounts(completed=5),
        map=PipelineStatusCounts(completed=5),
    )
    assert status.is_any_running is False


def test_batch_status_counts_includes_pipeline_running():
    """Test that includes_pipeline_running correctly distinguishes between running and non-running pipelines."""
    status = AssemblyAnalysisBatchStatusCounts(
        asa=PipelineStatusCounts(completed=5),
        virify=PipelineStatusCounts(running=2),
    )
    assert status.includes_pipeline_running(AssemblyAnalysisPipeline.ASA) is False
    assert status.includes_pipeline_running(AssemblyAnalysisPipeline.VIRIFY) is True


@pytest.mark.django_db(transaction=True)
def test_is_running_no_counts(assembly_with_analyses, tmp_path):
    """
    When pipeline_status_counts is empty, is_running should return False.
    """
    study = assembly_with_analyses[0].study
    batches = (
        workflows.models.AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
            study=study,
            pipeline=analyses.models.Analysis.PipelineVersions.v6,
            workspace_dir=tmp_path,
        )
    )
    batch = batches[0]
    assert batch.is_running() is False
    assert batch.is_running(AssemblyAnalysisPipeline.ASA) is False


@pytest.mark.django_db(transaction=True)
def test_is_running_with_running_asa(assembly_with_analyses, tmp_path):
    """
    When ASA has running analyses, is_running() and is_running(ASA) should return True.
    """
    study = assembly_with_analyses[0].study
    batches = (
        workflows.models.AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
            study=study,
            pipeline=analyses.models.Analysis.PipelineVersions.v6,
            workspace_dir=tmp_path,
        )
    )
    batch = batches[0]
    batch.pipeline_status_counts = AssemblyAnalysisBatchStatusCounts(
        asa=PipelineStatusCounts(running=2, pending=1),
    )
    batch.save()

    batch.refresh_from_db()
    assert batch.is_running() is True
    assert batch.is_running(AssemblyAnalysisPipeline.ASA) is True
    assert batch.is_running(AssemblyAnalysisPipeline.VIRIFY) is False


@pytest.mark.django_db(transaction=True)
def test_update_pipeline_status_counts_counts_no_results(
    assembly_with_analyses, tmp_path
):
    """NO_RESULTS has its own count: it is not COMPLETED and not FAILED."""
    study = assembly_with_analyses[0].study
    batch = (
        workflows.models.AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
            study=study,
            pipeline=analyses.models.Analysis.PipelineVersions.v6,
            workspace_dir=tmp_path,
        )[0]
    )
    first = batch.batch_analyses.first()
    batch.batch_analyses.update(
        virify_status=workflows.models.AssemblyAnalysisPipelineStatus.COMPLETED
    )
    batch.batch_analyses.filter(id=first.id).update(
        virify_status=workflows.models.AssemblyAnalysisPipelineStatus.NO_RESULTS
    )

    batch.update_pipeline_status_counts(AssemblyAnalysisPipeline.VIRIFY)

    counts = batch.pipeline_status_counts.virify
    assert counts.no_results == 1
    assert counts.completed == batch.batch_analyses.count() - 1
    assert counts.failed == 0


def test_pipeline_status_counts_loads_json_without_no_results():
    """Counts stored before NO_RESULTS existed still load."""
    counts = PipelineStatusCounts.model_validate({"completed": 2, "failed": 1})
    assert counts.no_results == 0
