import gzip
import shlex
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas.map import MapResultSchema
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_schema_directories,
)


def make_map_results(
    base_path: Path, identifier: str, combined_report: bool = True
) -> Path:
    """Write the MAP results of one assembly, like MAP v5 publishes them.

    :param base_path: The MAP output directory.
    :param identifier: The assembly accession.
    :param combined_report: False: no combined report, as when no protein has a VF or AMR hit.
    :return: The directory of the assembly results.
    """
    assembly_dir = base_path / identifier
    (assembly_dir / "gff").mkdir(parents=True)
    gff = assembly_dir / "gff" / f"{identifier}_mobilome.gff.gz"
    with gzip.open(gff, "wt") as f:
        f.write("##gff-version 3\n")
    gff.with_suffix(".gz.gzi").touch()
    gff.with_suffix(".gz.csi").touch()

    files = {
        # Empty when MAP discards no prediction
        f"{identifier}_discarded_mge.txt": "",
        f"{identifier}_overlap_report.txt": "contig\tcoord_1\tcoord_2\n",
        # MAP publishes more files; they must not be copied
        f"{identifier}_mobilome.fasta.gz": "",
        f"gff/{identifier}_user_mobilome_clean.gff.gz": "",
        f"gff/{identifier}_user_mobilome_extra.gff.gz": "",
        f"gff/{identifier}_user_mobilome_extra.gff.gz.csi": "",
        f"gff/{identifier}_user_mobilome_full.gff.gz": "",
        f"gff/{identifier}_user_mobilome_full.gff.gz.csi": "",
        f"prediction/isescan/{identifier}_1kb_contigs.fasta.tsv": "seqID\n",
    }
    if combined_report:
        files[f"{identifier}_combined_report.tsv"] = "protein_id\tcontig_id\n"
    for relative_path, content in files.items():
        path = assembly_dir / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    return assembly_dir


@pytest.mark.django_db
@pytest.mark.parametrize("combined_report", [True, False])
def test_import_map_results_adds_downloads(
    assembly_analysis, tmp_path, combined_report
):
    identifier = assembly_analysis.assembly.first_accession
    make_map_results(tmp_path, identifier, combined_report=combined_report)

    schema = MapResultSchema()
    schema.validate_results(tmp_path, identifier)
    downloads_count = AssemblyResultImporter(assembly_analysis).import_results(
        schema, tmp_path
    )

    expected = {
        f"mobilome-annotation/gff/{identifier}_mobilome.gff.gz",
        f"mobilome-annotation/{identifier}_discarded_mge.txt",
        f"mobilome-annotation/{identifier}_overlap_report.txt",
    }
    if combined_report:
        expected.add(f"mobilome-annotation/{identifier}_combined_report.tsv")
    downloads = assembly_analysis.downloads_as_objects
    assert {str(d.path) for d in downloads} == expected
    assert {d.download_group for d in downloads} == {"mobilome_annotation_pipeline"}
    gff = next(d for d in downloads if d.file_type == "gff")
    assert sorted(index.index_type for index in gff.index_file) == ["csi", "gzi"]
    assert downloads_count == len(expected)


@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def test_copy_map_results_copies_only_the_published_files(
    mock_run_deployment, tmp_path, prefect_harness
):
    mock_run_deployment.return_value = Mock(id="mock-flow-run-id")
    source_base = make_map_results(tmp_path / "map", "ERZ857107")
    destination_base = tmp_path / "ftp"

    errors = copy_schema_directories(
        schema=MapResultSchema(),
        source_base=source_base,
        destination_base=destination_base,
    )

    assert errors == []
    assert mock_run_deployment.call_count == 1
    parameters = mock_run_deployment.call_args.kwargs["parameters"]
    assert parameters["target"] == str(destination_base / "mobilome-annotation")
    command = shlex.split(parameters["move_command"])
    includes = [arg for arg in command if arg.startswith("--include=")]
    assert includes == [
        "--include=*/",
        "--include=/*_combined_report.tsv",
        "--include=/*_discarded_mge.txt",
        "--include=/*_overlap_report.txt",
        "--include=/gff/*_mobilome.gff.gz",
        "--include=/gff/*_mobilome.gff.gz.gzi",
        "--include=/gff/*_mobilome.gff.gz.csi",
    ]
    assert command[-1] == "--exclude=*"
