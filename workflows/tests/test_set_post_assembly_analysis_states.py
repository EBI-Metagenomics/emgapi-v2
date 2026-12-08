from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from analyses.models import Analysis
from workflows.flows.analysis.assembly.flows.import_asa_batch import import_asa_batch
from workflows.flows.analysis.assembly.tasks.set_post_assembly_analysis_states import (
    parse_asa_end_of_run_reports,
    update_analyses_from_asa_reports,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)

QC_FAILED = Analysis.AnalysisStates.ANALYSIS_QC_FAILED
QC_FAILED_REASON = f"{QC_FAILED}_reason"


@pytest.fixture
def analyses(raw_reads_mgnify_study, raw_reads_mgnify_sample, mgnify_assemblies):
    return [
        Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[i],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[i],
        )
        for i in range(3)
    ]


def _update(analyses, qc_failed: dict, analysed: dict) -> list[Analysis]:
    return update_analyses_from_asa_reports(
        analyses,
        qc_failed,
        analysed,
        Path("analysed_assemblies.csv"),
        logger=Mock(),
    )


@pytest.mark.django_db
def test_qc_failed_and_missing_assemblies_are_flagged(analyses):
    accessions = [a.assembly.first_accession for a in analyses]

    updated = _update(
        analyses,
        qc_failed={accessions[1]: "Too few contigs"},
        analysed={accessions[0]: "success"},
    )

    assert updated == analyses[1:]
    assert not analyses[0].status[QC_FAILED]
    assert analyses[1].status[QC_FAILED]
    assert analyses[1].status[QC_FAILED_REASON] == "Too few contigs"
    assert analyses[2].status[QC_FAILED]
    assert "missing from" in analyses[2].status[QC_FAILED_REASON]


@pytest.mark.django_db
def test_stale_qc_failed_flag_is_removed_for_analysed_assembly(analyses):
    """A re-run after a fix: ASA analysed the assembly, so the flag of the earlier attempt goes."""
    stale, untouched = analyses[0], analyses[1]
    stale.mark_status(QC_FAILED, reason="VIRIFY Validation error: bad GFF")

    updated = _update(
        [stale, untouched],
        qc_failed={},
        analysed={
            stale.assembly.first_accession: "success",
            untouched.assembly.first_accession: "success",
        },
    )

    assert updated == [stale]
    assert stale.status[QC_FAILED] is False
    assert QC_FAILED_REASON not in stale.status


def test_only_success_outcome_is_analysed(tmp_path):
    """ASA writes invalid_summary_gff to analysed_assemblies.csv: it is a failure."""
    analysed_csv = tmp_path / "analysed_assemblies.csv"
    analysed_csv.write_text("ERZ1,success\nERZ2,invalid_summary_gff\n")

    qc_failed, analysed = parse_asa_end_of_run_reports(
        tmp_path / "qc_failed_assemblies.csv", analysed_csv, logger=Mock()
    )

    assert analysed == {"ERZ1": "success"}
    assert "invalid_summary_gff" in qc_failed["ERZ2"]


@pytest.mark.django_db
@patch("workflows.flows.analysis.assembly.flows.import_asa_batch.import_pipeline_batch")
def test_asa_retry_keeps_the_earlier_success(
    mock_import_pipeline_batch,
    analyses,
    raw_reads_mgnify_study,
    tmp_path,
    prefect_harness,
):
    """A retry runs ASA only for the analyses that did not complete, and its reports list only them."""
    earlier_success, retried_success, retried_invalid_gff = analyses
    batch = AssemblyAnalysisBatch.objects.create(
        study=raw_reads_mgnify_study,
        workspace_dir=str(tmp_path),
        batch_type="assembly_analysis",
    )
    for analysis, asa_status in [
        (earlier_success, AssemblyAnalysisPipelineStatus.COMPLETED),
        (retried_success, AssemblyAnalysisPipelineStatus.RUNNING),
        (retried_invalid_gff, AssemblyAnalysisPipelineStatus.RUNNING),
    ]:
        AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch, analysis=analysis, asa_status=asa_status
        )
    asa_workspace = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA)
    asa_workspace.mkdir(parents=True)
    (asa_workspace / "analysed_assemblies.csv").write_text(
        f"{retried_success.assembly.first_accession},success\n"
        f"{retried_invalid_gff.assembly.first_accession},invalid_summary_gff\n"
    )

    import_asa_batch(batch.id)

    asa_statuses = dict(batch.batch_analyses.values_list("analysis_id", "asa_status"))
    assert asa_statuses == {
        earlier_success.id: AssemblyAnalysisPipelineStatus.COMPLETED,
        # The import (mocked here) sets COMPLETED after it imports the results
        retried_success.id: AssemblyAnalysisPipelineStatus.RUNNING,
        retried_invalid_gff.id: AssemblyAnalysisPipelineStatus.FAILED,
    }
    earlier_success.refresh_from_db()
    retried_invalid_gff.refresh_from_db()
    assert not earlier_success.status[QC_FAILED]
    assert retried_invalid_gff.status[QC_FAILED]
    assert "invalid_summary_gff" in retried_invalid_gff.status[QC_FAILED_REASON]
    mock_import_pipeline_batch.assert_called_once_with(
        batch.id, AssemblyAnalysisPipeline.ASA
    )
