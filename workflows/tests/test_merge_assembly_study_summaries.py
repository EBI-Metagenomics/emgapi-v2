import pytest

from analyses.models import Study
from ena.models import Study as ENAStudy
from workflows.flows.analyse_study_tasks.shared.study_summary import (
    merge_assembly_study_summaries,
)


@pytest.fixture
def study_with_results_dir(tmp_path):
    ena_study = ENAStudy.objects.create(accession="PRJEB12345", title="Test Study")
    study = Study.objects.create(
        ena_study=ena_study, title="Test Study", results_dir=str(tmp_path)
    )
    study.inherit_accessions_from_related_ena_object("ena_study")
    return study


@pytest.mark.django_db
def test_merge_without_summaries_dir_does_nothing(
    prefect_harness, study_with_results_dir
):
    """A version without batch partials (e.g. all its ASA analyses failed) is skipped."""
    assert (
        merge_assembly_study_summaries(
            study_with_results_dir.accession, pipeline_version="v6"
        )
        == []
    )


@pytest.mark.django_db
def test_merge_without_partials_keeps_merged_summaries(
    prefect_harness, study_with_results_dir, tmp_path
):
    """A second finalization must not delete the summaries that an earlier merge made."""
    study_dir = tmp_path / "asa_v6"
    (study_dir / "summaries").mkdir(parents=True)
    merged = (
        study_dir / f"{study_with_results_dir.first_accession}_ko_study_summary.tsv"
    )
    merged.write_text("data\n")

    assert (
        merge_assembly_study_summaries(
            study_with_results_dir.accession,
            cleanup_partials=True,
            pipeline_version="v6",
        )
        == []
    )
    assert merged.read_text() == "data\n"
