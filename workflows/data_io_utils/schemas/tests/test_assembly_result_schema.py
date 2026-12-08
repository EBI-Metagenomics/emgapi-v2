import shutil
from pathlib import Path

import pytest

from workflows.data_io_utils.file_rules.common_rules import FileExistsRule
from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas.assembly import AssemblyResultSchema

# This fixture has the assembly analysis pipeline v6.1 layout (with rnas/)
FIXTURE_RESULTS = Path("/app/data/tests/assembly_v6_output/ERP106708")
ASSEMBLY = "ERZ857107"


def _directory_schema(schema: AssemblyResultSchema, *folder_names: str):
    directories = schema.directories
    directory = None
    for folder_name in folder_names:
        directory = next(d for d in directories if d.folder_name == folder_name)
        directories = directory.subdirectories
    return directory


def test_v6_1_results_are_valid():
    schema = AssemblyResultSchema()

    validated = schema.validate_results(FIXTURE_RESULTS, ASSEMBLY)

    assert "rnas" in [d.path.name for d in validated.files]


def test_v6_results_without_rnas_directory_are_valid(tmp_path):
    # In v6 the RNA sequences were in taxonomy/, and there was no rnas/ directory
    shutil.copytree(FIXTURE_RESULTS / ASSEMBLY, tmp_path / ASSEMBLY)
    shutil.rmtree(tmp_path / ASSEMBLY / "rnas")

    AssemblyResultSchema().validate_results(tmp_path, ASSEMBLY)


def test_rnas_directory_is_copied_as_one_optional_tree():
    rnas = _directory_schema(AssemblyResultSchema(), "rnas")

    assert rnas.external_folder_name == "rnas"
    assert rnas.validation_rules == []
    assert [f.get_filename(ASSEMBLY) for f in rnas.files] == [
        f"{ASSEMBLY}_{category}.fasta.gz"
        for category in ["SSU", "LSU", "5S", "5_8S", "other_ncRNA"]
    ]
    assert all(FileExistsRule not in f.validation_rules for f in rnas.files)


def test_sanntis_gff_has_the_published_file_name():
    sanntis = _directory_schema(
        AssemblyResultSchema(), "pathways-and-systems", "sanntis"
    )
    gff_names = [
        f.get_filename(ASSEMBLY)
        for f in sanntis.files
        if f.filename_template.endswith(".gff.gz")
    ]

    assert gff_names == [f"{ASSEMBLY}_sanntis.gff.gz"]
    assert (
        FIXTURE_RESULTS / ASSEMBLY / "pathways-and-systems" / "sanntis" / gff_names[0]
    ).is_file()


@pytest.mark.django_db
def test_import_v6_1_results_adds_ko_hits_and_sanntis_gff_downloads(
    assembly_analysis, tmp_path
):
    identifier = assembly_analysis.assembly.first_accession
    shutil.copytree(FIXTURE_RESULTS / ASSEMBLY, tmp_path / identifier)
    for path in list((tmp_path / identifier).rglob(f"{ASSEMBLY}*")):
        path.rename(path.with_name(path.name.replace(ASSEMBLY, identifier)))

    schema = AssemblyResultSchema()
    schema.validate_results(tmp_path, identifier)
    AssemblyResultImporter(assembly_analysis).import_results(schema, tmp_path)

    downloads = {
        str(d.path): d.download_group for d in assembly_analysis.downloads_as_objects
    }
    kegg = "functional-annotation/kegg"
    assert downloads[f"{kegg}/{identifier}_ko_hits.tblout.gz"] == (
        "functional_annotation.kegg"
    )
    assert downloads[f"{kegg}/{identifier}_ko_hits.domtblout.gz"] == (
        "functional_annotation.kegg"
    )
    assert (
        downloads[f"pathways-and-systems/sanntis/{identifier}_sanntis.gff.gz"]
        == "pathways_and_systems.sanntis"
    )
    # The fixture has only the other ncRNA FASTA: the other RNA files are optional
    rna_downloads = {path for path in downloads if path.startswith("rnas/")}
    assert rna_downloads == {f"rnas/{identifier}_other_ncRNA.fasta.gz"}
    assert downloads[f"rnas/{identifier}_other_ncRNA.fasta.gz"] == "rnas"
