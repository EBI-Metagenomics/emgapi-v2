import shlex
import shutil
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from activate_django_first import EMG_CONFIG

from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas.assembly import AssemblyResultSchema
from workflows.data_io_utils.schemas.map import MapResultSchema
from workflows.data_io_utils.schemas.virify import VirifyResultSchema
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_schema_directories,
)

# VIRify v3 results: only the final GFF (with its indexes)
VIRIFY_V3_GFF_DIR = Path("/app/data/tests/virify_v3_output/08-final/gff")


def make_virify_results(base_path: Path, identifier: str, v4_1: bool = True) -> Path:
    """Write the VIRify results of one assembly, like VIRify v4.1.0 publishes them.

    :param base_path: The VIRify output directory.
    :param identifier: The assembly accession.
    :param v4_1: False: only the final GFF, like VIRify v3.
    :return: The directory of the assembly results.
    """
    assembly_dir = base_path / identifier
    gff_dir = assembly_dir / "08-final" / "gff"
    gff_dir.mkdir(parents=True)
    for source in VIRIFY_V3_GFF_DIR.iterdir():
        shutil.copy(source, gff_dir / source.name.replace("ERZ857107", identifier))
    if not v4_1:
        return assembly_dir

    files = {
        f"08-final/{identifier}_detection_evidence.tsv": "sequence_id\tcategory\n",
        # VIRify publishes more files in 08-final; they must not be copied
        "08-final/contigs/prophages_original.fasta": ">contig_1\nACGT\n",
        f"01-predictions/virfinder/{identifier}_virfinder.tsv": "name\tscore\n",
        f"01-predictions/pprmeta/{identifier}_pprmeta.csv": "Header,Possible_source\n",
        "01-predictions/virsorter2/final-viral-score.tsv": "seqname\tmax_score\n",
        "01-predictions/virsorter2/final-viral-boundary.tsv": "seqname\ttrim_bp_start\n",
        "01-predictions/virsorter2/virsorter_metadata.tsv": "contig\tcategory\n",
        # Only two categories: the third category was not found
        "07-checkv/high_confidence_viral_contigs_quality_summary.tsv": "contig_id\n",
        "07-checkv/prophages_quality_summary.tsv": "contig_id\n",
    }
    for relative_path, content in files.items():
        path = assembly_dir / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    return assembly_dir


@pytest.mark.django_db
def test_import_virify_v4_1_results_adds_downloads(assembly_analysis, tmp_path):
    identifier = assembly_analysis.assembly.first_accession
    make_virify_results(tmp_path, identifier)

    schema = VirifyResultSchema()
    schema.validate_results(tmp_path, identifier)
    downloads_count = AssemblyResultImporter(assembly_analysis).import_results(
        schema, tmp_path
    )

    downloads = {
        str(d.path): d.download_group for d in assembly_analysis.downloads_as_objects
    }
    assert downloads == {
        f"virify/08-final/gff/{identifier}_virify.gff.gz": "virify",
        f"virify/08-final/{identifier}_detection_evidence.tsv": "virify",
        f"virify/01-predictions/virfinder/{identifier}_virfinder.tsv": "virify.predictions",
        f"virify/01-predictions/pprmeta/{identifier}_pprmeta.csv": "virify.predictions",
        "virify/01-predictions/virsorter2/final-viral-score.tsv": "virify.predictions",
        "virify/01-predictions/virsorter2/final-viral-boundary.tsv": "virify.predictions",
        "virify/01-predictions/virsorter2/virsorter_metadata.tsv": "virify.predictions",
        "virify/07-checkv/high_confidence_viral_contigs_quality_summary.tsv": "virify.checkv",
        "virify/07-checkv/prophages_quality_summary.tsv": "virify.checkv",
    }
    assert downloads_count == len(downloads)


@pytest.mark.django_db
def test_import_virify_v3_results_adds_only_the_gff(assembly_analysis, tmp_path):
    identifier = assembly_analysis.assembly.first_accession
    make_virify_results(tmp_path, identifier, v4_1=False)

    schema = VirifyResultSchema()
    schema.validate_results(tmp_path, identifier)
    AssemblyResultImporter(assembly_analysis).import_results(schema, tmp_path)

    assert [str(d.path) for d in assembly_analysis.downloads_as_objects] == [
        f"virify/08-final/gff/{identifier}_virify.gff.gz"
    ]


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_virify_results_copies_only_published_files_of_08_final(
    mock_run_deployment, tmp_path, prefect_harness
):
    mock_run_deployment.return_value = Mock(id="mock-flow-run-id")
    source_base = make_virify_results(tmp_path / "virify", "ERZ857107")
    destination_base = tmp_path / "ftp"

    errors = copy_schema_directories(
        schema=VirifyResultSchema(),
        source_base=source_base,
        destination_base=destination_base,
    )

    assert errors == []
    commands = {
        call.kwargs["parameters"]["target"]: shlex.split(
            call.kwargs["parameters"]["move_command"]
        )
        for call in mock_run_deployment.call_args_list
    }
    assert sorted(commands) == sorted(
        str(destination_base / "virify" / folder)
        for folder in ["01-predictions", "07-checkv", "08-final"]
    )
    final_command = commands[str(destination_base / "virify" / "08-final")]
    assert "--include=/*_detection_evidence.tsv" in final_command
    assert "--include=/gff/**" in final_command
    assert "--include=*.fasta" not in final_command
    assert final_command[-1] == "--exclude=*"
    assert "--include=*.tsv" in commands[str(destination_base / "virify" / "07-checkv")]


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_virify_v3_results_skips_missing_optional_folders(
    mock_run_deployment, tmp_path, prefect_harness
):
    mock_run_deployment.return_value = Mock(id="mock-flow-run-id")
    source_base = make_virify_results(tmp_path / "virify", "ERZ857107", v4_1=False)

    errors = copy_schema_directories(
        schema=VirifyResultSchema(),
        source_base=source_base,
        destination_base=tmp_path / "ftp",
    )

    assert errors == []
    assert [
        call.kwargs["parameters"]["target"]
        for call in mock_run_deployment.call_args_list
    ] == [str(tmp_path / "ftp" / "virify" / "08-final")]


def test_virify_schema_folders_match_the_config():
    final_dir = next(
        d
        for d in VirifyResultSchema().directories
        if d.folder_name == EMG_CONFIG.virify_pipeline.final_folder
    )
    gff_dir = final_dir.subdirectories[0]

    # The MAP samplesheet finds the VIRify GFF with final_gff_folder
    assert (
        f"{final_dir.folder_name}/{gff_dir.folder_name}"
        == EMG_CONFIG.virify_pipeline.final_gff_folder
    )


def test_virify_has_results_when_the_final_gff_exists(tmp_path):
    make_virify_results(tmp_path, "ERZ000001", v4_1=False)

    assert VirifyResultSchema().has_results(tmp_path, "ERZ000001")


def test_virify_has_no_results_without_the_final_gff(tmp_path):
    # VIRify found no viral sequence: 08-final exists, without the GFF
    (tmp_path / "ERZ000001" / "08-final" / "gff").mkdir(parents=True)

    assert not VirifyResultSchema().has_results(tmp_path, "ERZ000001")


def test_virify_has_no_results_without_the_assembly_folder(tmp_path):
    assert not VirifyResultSchema().has_results(tmp_path, "ERZ000001")


def test_has_results_is_true_by_default(tmp_path):
    # ASA and MAP: missing results are a validation error, not "no results"
    assert AssemblyResultSchema().has_results(tmp_path, "ERZ000001")
    assert MapResultSchema().has_results(tmp_path, "ERZ000001")
