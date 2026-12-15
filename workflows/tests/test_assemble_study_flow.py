import glob
import json
import logging
import os
import shutil
from pathlib import Path
from typing import List, Optional, Union
from unittest.mock import Mock, patch

import pandas as pd
import pytest
from django.conf import settings
from prefect import flow
from prefect.artifacts import Artifact
from pydantic import BaseModel

import analyses.models
import ena.models
from workflows.data_io_utils.file_rules.base_rules import GlobRule
from workflows.data_io_utils.file_rules.nodes import Directory
from workflows.data_io_utils.miassembler_utils import miassembler_run_output_dir
from workflows.ena_utils.ena_policies import (
    ENALibrarySourcePolicy,
    ENALibraryStrategyPolicy,
)
from workflows.flows.analyse_study_tasks.cleanup_pipeline_directories import (
    # delete_study_results_dir,
    delete_assemble_study_nextflow_workdir,
)
from workflows.flows.assemble_study import (
    AssemblerChoices,
    assemble_study,
)
from workflows.flows.assemble_study_tasks.assemble_samplesheets import (
    get_reference_genome,
    run_assembler_for_samplesheet,
    update_assemblers_and_contaminant_ref_of_assemblies_from_samplesheet,
)
from workflows.flows.assemble_study_tasks.make_samplesheets import (
    make_samplesheet,
    make_samplesheets_for_runs_to_assemble,
)
from workflows.flows.assemble_study_tasks.study_has_existing_tpa import (
    study_has_existing_tpa,
)
from workflows.prefect_utils.analyses_models_helpers import mark_assembly_status
from workflows.prefect_utils.testing_utils import (
    combine_caplog_records,
    should_not_mock_httpx_requests_to_prefect_server,
)

EMG_CONFIG = settings.EMG_CONFIG


@pytest.fixture
def assembly_study_input_mocker(biome_choices, user_choices):
    ## Pretend that a human resumed the flow with the biome picker, and then with the assembler selector.

    class MockAssembleStudyInput(BaseModel):
        biome: biome_choices
        assembler: AssemblerChoices
        webin_owner: Optional[str]
        watchers: List[user_choices]
        wait_for_samplesheet_editing: bool
        library_strategy_policy: ENALibraryStrategyPolicy
        library_source_policy: ENALibrarySourcePolicy

    return MockAssembleStudyInput


@patch(
    "workflows.flows.assemble_study_tasks.study_has_existing_tpa.create_markdown_artifact"
)
@patch("workflows.flows.assemble_study_tasks.study_has_existing_tpa.get_run_logger")
@patch(
    "workflows.flows.assemble_study_tasks.study_has_existing_tpa.ENAAPIRequest.get",
    autospec=True,
)
def test_study_has_existing_tpa(
    mock_ena_get, mock_get_run_logger, mock_create_markdown_artifact
):
    mock_ena_get.side_effect = [
        [
            {
                "study_accession": "PRJEB1",
                "secondary_study_accession": "ERP1",
            }
        ],
        [
            {
                "study_accession": "PRJEB2",
                "secondary_study_accession": "ERP2",
                "study_title": "Assembly of ERP1",
            }
        ],
    ]
    assert study_has_existing_tpa.fn("ERP1") == ["PRJEB2"]
    title_query = str(mock_ena_get.call_args_list[1].args[0].query)
    assert "study_title=PRJEB1" in title_query
    assert "study_title=ERP1" in title_query
    mock_get_run_logger.return_value.info.assert_called_once_with(
        f"Plausible assembly TPA study PRJEB2: Assembly of ERP1. "
        f"{EMG_CONFIG.ena.browser_view_url_prefix}/PRJEB2"
    )
    mock_create_markdown_artifact.assert_called_once_with(
        key="possible-tpa-studies",
        markdown=(
            "# Reads study ERP1\n ## Possible existing TPA studies:\n"
            f"\n* [PRJEB2]({EMG_CONFIG.ena.browser_view_url_prefix}/PRJEB2): Assembly of ERP1"
        ),
    )


@patch(
    "workflows.flows.assemble_study_tasks.study_has_existing_tpa.ENAAPIRequest.get",
    autospec=True,
    return_value=[],
)
@patch("workflows.flows.assemble_study_tasks.study_has_existing_tpa.get_run_logger")
@patch(
    "workflows.flows.assemble_study_tasks.study_has_existing_tpa.create_markdown_artifact"
)
def test_study_has_existing_tpa_continues_when_study_is_unavailable(
    mock_create_markdown_artifact, mock_get_run_logger, mock_ena_get
):
    assert not study_has_existing_tpa.fn("ERP1")
    assert "Could not check ENA for existing assemblies of ERP1" in (
        mock_get_run_logger.return_value.warning.call_args.args[0]
    )
    assert "Could not check ENA for existing assemblies of ERP1" in (
        mock_create_markdown_artifact.call_args.kwargs["markdown"]
    )


@pytest.mark.httpx_mock(should_mock=should_not_mock_httpx_requests_to_prefect_server)
@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "mock_suspend_flow_run", ["workflows.flows.assemble_study"], indirect=True
)
@patch("workflows.flows.assemble_study.get_study_readruns_from_ena", return_value=[])
@patch("workflows.flows.assemble_study.study_has_existing_tpa", return_value=["PRJEB2"])
def test_existing_tpa_input_does_not_collide_with_assemble_study_input(
    mock_study_has_existing_tpa,
    mock_get_study_readruns_from_ena,
    prefect_harness,
    mock_suspend_flow_run,
    raw_reads_mgnify_study,
):
    """
    Proceeding past the existing-TPA suspend must not reuse its input key for the
    next suspend; Prefect would otherwise return {"proceed": True} as AssembleStudyInput.
    """

    class StopAtAssembleStudyInput(Exception):
        pass

    mock_suspend_flow_run.side_effect = [
        Mock(proceed=True),
        StopAtAssembleStudyInput(),
    ]

    with pytest.raises(StopAtAssembleStudyInput):
        assemble_study(raw_reads_mgnify_study.ena_study.accession, upload=False)

    tpa_suspend, assemble_study_suspend = mock_suspend_flow_run.call_args_list
    assert tpa_suspend.kwargs["key"] != assemble_study_suspend.kwargs["key"]


def simulate_copy_results(
    source: Path, target: Path, allowed_extensions: Union[set, list], logger=None
):
    for fp in source.rglob("**/*"):
        if fp.name.split(".")[-1] in allowed_extensions:
            target_ = target / fp.relative_to(source)
            if logger:
                logger.info(f"Copying analysis results file {fp} to {target_}.")
            target_.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(fp, target_)
            continue


@pytest.mark.flaky(
    reruns=2
)  # sometimes fails due to missing report CSV. maybe xdist or shared tmp-dir problem?
@pytest.mark.httpx_mock(should_mock=should_not_mock_httpx_requests_to_prefect_server)
@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "mock_suspend_flow_run", ["workflows.flows.assemble_study"], indirect=True
)
@patch("workflows.flows.assemble_study.study_has_existing_tpa", return_value=False)
@patch("workflows.flows.assemble_study_tasks.make_samplesheets.queryset_hash")
def test_prefect_assemble_study_flow(
    mock_queryset_hash_for_assemblies,
    mock_study_has_existing_tpa,
    prefect_harness,
    httpx_mock,
    ena_any_sample_metadata,
    mock_suspend_flow_run,
    mock_job_process,
    mock_process_completion,
    top_level_biomes,
    assemblers,
    admin_user,
    biome_choices,
    user_choices,
    assembly_study_input_mocker,
):
    logger = logging.getLogger("assemble_study_flow_test")

    ### ENA MOCKING ###
    accession = "SRP1"
    study_accession = "PRJNA1"
    number_of_runs = 9
    number_not_assembled_runs = 1

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=study&"
        f"query=%22%28study_accession%3D{accession}+OR+secondary_study_accession%3D{accession}%29%22&"
        f"fields=study_accession&"
        f"limit=&"
        f"format=json&"
        f"dataPortal=metagenome",
        json=[{"study_accession": accession}],
    )

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=study&"
        f"query=%22%28study_accession={accession}%20OR%20secondary_study_accession={accession}%29%22&"
        f"limit=10&"
        f"format=json&"
        f"fields={','.join(EMG_CONFIG.ena.study_metadata_fields)}&"
        f"dataPortal=metagenome",
        json=[
            {
                "study_title": "Metagenome of a wookie",
                "secondary_study_accession": "SRP1",
                "study_accession": f"{study_accession}",
            }
        ],
    )

    """
    Runs description:
    SRR123456: correct PE, WGS MetaG - metaspades
    SRR234567: correct PE, WGS MetaG - metaspades (with failure)
    SRR345678: correct SE, WGS MetaG - megahit
    SRR456789: correct SE, WGS MetaG, LR - Flye
    SRR567890: correct SE, WGS MetaG, ION_TORRENT - spades
    SRR678901: correct PE, WGA MetaG - metaspades
    SRR789012: correct PE, WGA MetaT - metaspades
    SRR890123: incorrect SE, WGS MetaG - metaspades
    SRR901234: incorrect PE, WGA MetaG - megahit
    """
    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=read_run"
        f"&query=%22%28study_accession={study_accession}%20OR%20secondary_study_accession={study_accession}%29%22"
        f"&limit=10000"
        f"&format=json"
        f"&fields=run_accession%2Csample_accession%2Csample_title%2Csecondary_sample_accession%2Cfastq_md5%2Cfastq_ftp%2Clibrary_layout%2Clibrary_strategy%2Clibrary_source%2Cscientific_name%2Chost_tax_id%2Chost_scientific_name%2Cinstrument_platform%2Cinstrument_model%2Clocation%2Clat%2Clon"
        f"&dataPortal=metagenome",
        json=[
            {
                "sample_accession": "SAMN01",
                "sample_title": "Wookie hair 1 (PE assembled with metaspades)",
                "secondary_sample_accession": "SRS1",
                "run_accession": "SRR123456",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR123456/SRR123456_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR123456/SRR123456_2.fastq.gz",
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
            {
                "sample_accession": "SAMN02",
                "sample_title": "Wookie hair 2 (PE failed assembling with metaspades)",
                "secondary_sample_accession": "SRS2",
                "run_accession": "SRR234567",
                "fastq_md5": "456;xyz",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR234567/SRR234567_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR234567/SRR234567_2.fastq.gz",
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
            {
                "sample_accession": "SAMN03",
                "sample_title": "Wookie hair 3 (SE should be assembled with megahit)",
                "secondary_sample_accession": "SRS3",
                "run_accession": "SRR345678",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR345678/SRR345678.fastq.gz",
                "library_layout": "SINGLE",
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
            {
                "sample_accession": "SAMN04",
                "sample_title": "Wookie hair 4 (LR should be assembled with flye)",
                "secondary_sample_accession": "SRS4",
                "run_accession": "SRR456789",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR456789/SRR456789.fastq.gz",
                "library_layout": "SINGLE",
                "library_strategy": "WGS",
                "library_source": "METAGENOMIC",
                "scientific_name": "metagenome",
                "host_tax_id": "7460",
                "host_scientific_name": "Apis mellifera",
                "instrument_platform": "OXFORD_NANOPORE",
                "instrument_model": "MinION",
                "lat": "52",
                "lon": "0",
                "location": "hinxton",
            },
            {
                "sample_accession": "SAMN05",
                "sample_title": "Wookie hair 5 (ION_TORRENT should be assembled with spades)",
                "secondary_sample_accession": "SRS5",
                "run_accession": "SRR567890",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR567890/SRR567890.fastq.gz",
                "library_layout": "SINGLE",
                "library_strategy": "WGS",
                "library_source": "METAGENOMIC",
                "scientific_name": "metagenome",
                "host_tax_id": "7460",
                "host_scientific_name": "Apis mellifera",
                "instrument_platform": "ION_TORRENT",
                "instrument_model": "Ion Torrent Proton",
                "lat": "52",
                "lon": "0",
                "location": "hinxton",
            },
            {
                "sample_accession": "SAMN06",
                "sample_title": "Wookie hair 6 (PE labeled as WGA and METAGENOMIC)",
                "secondary_sample_accession": "SRS6",
                "run_accession": "SRR678901",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR678901/SRR678901_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR678901/SRR678901_2.fastq.gz",
                "library_layout": "PAIRED",
                "library_strategy": "WGA",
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
            {
                "sample_accession": "SAMN07",
                "sample_title": "Wookie hair 7 (PE labeled as WGA and METATRANSCRIPTOMIC)",
                "secondary_sample_accession": "SRS7",
                "run_accession": "SRR789012",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR789012/SRR789012_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR789012/SRR789012_2.fastq.gz",
                "library_layout": "PAIRED",
                "library_strategy": "WGA",
                "library_source": "METATRANSCRIPTOMIC",
                "scientific_name": "metagenome",
                "host_tax_id": "7460",
                "host_scientific_name": "Apis mellifera",
                "instrument_platform": "ILLUMINA",
                "instrument_model": "Illumina MiSeq",
                "lat": "52",
                "lon": "0",
                "location": "hinxton",
            },
            {
                "sample_accession": "SAMN08",
                "sample_title": "Wookie hair 8 (PE labeled as SE, should use changed LL)",
                "secondary_sample_accession": "SRS8",
                "run_accession": "SRR890123",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR890123/SRR890123_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR890123/SRR890123_2.fastq.gz",
                "library_layout": "SINGLE",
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
            {
                "sample_accession": "SAMN09",
                "sample_title": "Wookie hair 9 (SE labeled as PE, should use changed LL)",
                "secondary_sample_accession": "SRS9",
                "run_accession": "SRR901234",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.sra.example.org/vol/fastq/SRR901234/SRR901234.fastq.gz",
                "library_layout": "PAIRED",
                "library_strategy": "WGA",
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
        if wait_for_input.__name__ == "AssembleStudyInput":
            return assembly_study_input_mocker(
                biome=biome_choices["root.engineered"],
                assembler=AssemblerChoices.pipeline_default,
                webin_owner=None,
                watchers=[user_choices[admin_user.username]],
                wait_for_samplesheet_editing=False,
                library_strategy_policy=ENALibraryStrategyPolicy.ONLY_IF_CORRECT_IN_ENA,
                library_source_policy=ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME,
            )

    mock_suspend_flow_run.side_effect = suspend_side_effect

    samplesheet_hash = "abc123"
    mock_queryset_hash_for_assemblies.return_value = samplesheet_hash

    assembly_folder = (
        Path(f"{EMG_CONFIG.slurm.default_workdir}")
        / Path(study_accession)
        / Path(
            f"{EMG_CONFIG.assembler.pipeline_name}_{EMG_CONFIG.assembler.pipeline_version}"
        )
        / Path(samplesheet_hash)
    )
    assembly_folder.mkdir(exist_ok=True, parents=True)

    with open(f"{assembly_folder}/assembled_runs.csv", "w") as file:
        file.write("SRR123456,metaspades,3.15.5\n")
        file.write("SRR345678,megahit,1.2.9\n")
        file.write("SRR456789,flye,2.9.5\n")
        file.write("SRR567890,spades,3.15.5\n")
        file.write("SRR678901,metaspades,3.15.5\n")
        file.write("SRR789012,metaspades,3.15.5\n")
        file.write("SRR890123,metaspades,3.15.5\n")
        file.write("SRR901234,megahit,1.2.9")

    with open(f"{assembly_folder}/qc_failed_runs.csv", "w") as file:
        file.write("SRR234567,filter_ratio_threshold_exceeded")

    # create fake results folders
    created_coverage_folders = [
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR1234/SRR123456/assembly/metaspades/3.15.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR3456/SRR345678/assembly/megahit/1.2.9/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR3456/SRR345678/assembly/megahit/1.2.9/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR4567/SRR456789/assembly/flye/2.9.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR5678/SRR567890/assembly/spades/3.15.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR6789/SRR678901/assembly/metaspades/3.15.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR7890/SRR789012/assembly/metaspades/3.15.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR8901/SRR890123/assembly/metaspades/3.15.5/coverage/",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR9012/SRR901234/assembly/megahit/1.2.9/coverage/",
    ]

    for folder in created_coverage_folders:
        os.makedirs(
            folder,
            exist_ok=True,
        )

    # create fake coverage files
    created_coverage_files = [
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR1234/SRR123456/assembly/metaspades/3.15.5/coverage/SRR123456_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR3456/SRR345678/assembly/megahit/1.2.9/coverage/SRR345678_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR4567/SRR456789/assembly/flye/2.9.5/coverage/SRR456789_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR5678/SRR567890/assembly/spades/3.15.5/coverage/SRR567890_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR6789/SRR678901/assembly/metaspades/3.15.5/coverage/SRR678901_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR7890/SRR789012/assembly/metaspades/3.15.5/coverage/SRR789012_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR8901/SRR890123/assembly/metaspades/3.15.5/coverage/SRR890123_coverage.json",
        f"{assembly_folder}/PRJNA1/PRJNA1/SRR9012/SRR901234/assembly/megahit/1.2.9/coverage/SRR901234_coverage.json",
    ]

    for cov_file in created_coverage_files:
        with open(
            cov_file,
            "w",
        ) as file:
            json.dump(
                {"coverage": 0.04760503915318373, "coverage_depth": 273.694}, file
            )

    ### RUN WORKFLOW ###
    assemble_study(accession, upload=False)

    ### MOCKS WERE ALL CALLED ###
    mock_suspend_flow_run.assert_called()
    mock_job_process.assert_called()
    mock_process_completion.assert_called()

    ### CLUSTER JOBS WERE SUBMITTED AND LOGGED AS EXPECTED ###
    assembly_samplesheet_table = Artifact.get("miassembler-initial-sample-sheet")
    assert assembly_samplesheet_table.type == "table"
    table_data = json.loads(assembly_samplesheet_table.data)
    assert len(table_data) == number_of_runs
    # OXFORD_NANOPORE platform should be converted to 'ont' in samplesheet
    assert table_data[3]["platform"] == "ont"
    # ION_TORRENT should be iontorrent
    assert table_data[4]["platform"] == "iontorrent"
    # Check the genome used to decontamination
    assert table_data[4]["contaminant_reference"].startswith("honeybee")

    ### DB OBJECTS WERE CREATED AS EXPECTED ###
    assert ena.models.Study.objects.count() == 1
    assert analyses.models.Study.objects.count() == 1
    mgys = analyses.models.Study.objects.select_related("ena_study").first()
    assert mgys.ena_study == ena.models.Study.objects.first()
    assert mgys.watchers.filter(id=admin_user.id).exists()

    assert ena.models.Sample.objects.count() == number_of_runs
    assert analyses.models.Sample.objects.count() == number_of_runs
    assert analyses.models.Run.objects.count() == number_of_runs
    assert analyses.models.Assembly.objects.count() == number_of_runs

    assembly = analyses.models.Assembly.objects.filter(
        runs__ena_accessions__contains=["SRR123456"]
    ).first()
    assert 0.0475 < assembly.metadata.get("coverage") < 0.0477

    assert assembly.dir == f"{assembly_folder}/PRJNA1/PRJNA1/SRR1234/SRR123456"

    assert (
        analyses.models.Assembly.objects.filter(status__assembly_completed=True).count()
        == number_of_runs - number_not_assembled_runs
    )
    # for SE assembler should be swapped to megahit
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact="megahit"
        ).count()
        == 2
    )
    # but platform ION_TORRENT SE should be assembled with spades
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact="spades"
        ).count()
        == 1
    )
    # illumina PE reads assembled with metaspades
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact="metaspades"
        ).count()
        == 5
    )
    # platform OXFORD_NANOPORE should be assembled with Flye as LR
    assert (
        analyses.models.Assembly.objects.filter(assembler__name__iexact="flye").count()
        == 1
    )

    failed_assembly: analyses.models.Assembly = analyses.models.Assembly.objects.get(
        status__pre_assembly_qc_failed=True
    )

    assert (
        failed_assembly.status["pre_assembly_qc_failed_reason"]
        == "filter_ratio_threshold_exceeded"
    )

    # simulate copy_v6_pipeline_results and copy_v6_summaries
    mgys = analyses.models.Study.objects.select_related("ena_study").first()
    logger.info(f"Got MGnify study {mgys}")
    assert mgys is not None
    mgys.results_dir = str(Path(*Path(assembly_folder).parts[:-1]))
    mgys.external_results_dir = (
        f"/tmp/external/{study_accession[:-3]}/{study_accession}"
    )
    mgys.save()
    assert mgys.results_dir is not None
    assert mgys.external_results_dir is not None

    source = mgys.results_dir_path
    target = Path(mgys.external_results_dir)
    shutil.rmtree(target, ignore_errors=True)

    # test deleting where not everything is copied
    allowed_extensions = {
        "yml",
        "yaml",
        "txt",
        "tsv",
        "mseq",
        "html",
        "fa",
        "json",
        "gz",
        "fasta",
        # "csv",
        "deoverlapped",
    }
    simulate_copy_results(source, target, allowed_extensions, logger=logger)
    # delete_study_results_dir(mgys.results_dir_path, mgys)
    assert mgys.results_dir_path.is_dir()

    # test deleting where everything is copied
    allowed_extensions = {
        "yml",
        "yaml",
        "txt",
        "tsv",
        "mseq",
        "html",
        "fa",
        "json",
        "gz",
        "fasta",
        "csv",
        "deoverlapped",
    }
    simulate_copy_results(source, target, allowed_extensions, logger=logger)
    # delete_study_results_dir(mgys.results_dir_path, mgys)
    # assert not mgys.results_dir_path.is_dir()

    # check external directory files
    n = len(list(glob.glob(f"{mgys.external_results_dir}/**/*", recursive=True)))
    logger.info(
        f"External results directory {mgys.external_results_dir} has {n} files."
    )
    Directory(
        path=Path(mgys.external_results_dir),
        glob_rules=[
            GlobRule(
                rule_name="Recursive number of files",
                glob_pattern="**/*",
                test=lambda x: len(list(x)) == 62,
            )
        ],
    )

    # test Nextflow workdir cleanup
    nextflow_workdir = (
        Path("/tmp/work")
        / Path(study_accession)
        / Path(
            f"{EMG_CONFIG.rawreads_pipeline.pipeline_name}_{EMG_CONFIG.rawreads_pipeline.pipeline_version}"
        )
        / samplesheet_hash
    )
    # generate plausible nextflow directories
    os.makedirs(nextflow_workdir / "h5" / "h5scdo9q3u4nefpsldkfvubqp349", exist_ok=True)
    assert nextflow_workdir.is_dir()

    assemblies_to_attempt = (
        analyses.models.Assembly.objects.filter(
            reads_study__accession__exact=mgys.accession,
        )
        .order_by("id")
        .values_list("id", flat=True)
    )
    logger.info(f"Assemblies to attempt: {assemblies_to_attempt}.")

    # set one of the analyses to incomplete
    analysis_obj = analyses.models.Assembly.objects.get(pk=assemblies_to_attempt[0])
    analysis_obj.mark_status(
        analyses.models.Assembly.AssemblyStates.ASSEMBLY_FAILED, True
    )
    delete_assemble_study_nextflow_workdir(nextflow_workdir, assemblies_to_attempt)
    assert nextflow_workdir.is_dir()

    # set it to complete
    analysis_obj.mark_status(
        analyses.models.Assembly.AssemblyStates.ASSEMBLY_FAILED, False
    )
    delete_assemble_study_nextflow_workdir(nextflow_workdir, assemblies_to_attempt)
    assert not nextflow_workdir.is_dir()

    shutil.rmtree(assembly_folder, ignore_errors=True)


@pytest.mark.flaky(
    reruns=2
)  # sometimes fails due to missing report CSV. maybe xdist or shared tmp-dir problem?
@pytest.mark.httpx_mock(should_mock=should_not_mock_httpx_requests_to_prefect_server)
@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "mock_suspend_flow_run", ["workflows.flows.assemble_study"], indirect=True
)
@patch("workflows.flows.assemble_study.study_has_existing_tpa", return_value=False)
@patch("workflows.flows.assemble_study_tasks.make_samplesheets.queryset_hash")
def test_prefect_assemble_private_study_flow(
    mock_queryset_hash_for_assemblies,
    mock_study_has_existing_tpa,
    prefect_harness,
    ena_any_sample_metadata,
    httpx_mock,
    mock_suspend_flow_run,
    mock_job_process,
    mock_process_completion,
    top_level_biomes,
    assemblers,
    admin_user,
    user_choices,
    biome_choices,
    assembly_study_input_mocker,
):
    ### ENA MOCKING ###
    accession = "SRP1"
    study_accession = "PRJNA1"

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=study&"
        f"query=%22%28study_accession%3D{accession}+OR+secondary_study_accession%3D{accession}%29%22&"
        f"fields=study_accession&"
        f"limit=&"
        f"format=json&"
        f"dataPortal=metagenome",
        match_headers={
            "Authorization": "Basic ZGNjX2Zha2U6bm90LWEtZGNjLXB3"
        },  # dcc_fake:not-a-dcc-pw
        json=[{"study_accession": accession}],
    )

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=study&"
        f"query=%22%28study_accession%3D{accession}+OR+secondary_study_accession%3D{accession}%29%22&"
        f"fields=study_accession&"
        f"limit=&"
        f"format=json&"
        f"dataPortal=metagenome",
        match_headers={},  # public call should not find private study
        json=[],
    )

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=study&"
        f"query=%22%28study_accession={accession}%20OR%20secondary_study_accession={accession}%29%22&"
        f"limit=10&"
        f"format=json&"
        f"fields={','.join(EMG_CONFIG.ena.study_metadata_fields)}&"
        f"dataPortal=metagenome",
        match_headers={
            "Authorization": "Basic ZGNjX2Zha2U6bm90LWEtZGNjLXB3"
        },  # dcc_fake:not-a-dcc-pw
        json=[
            {
                "study_title": "Metagenome of a wookie",
                "secondary_study_accession": "SRP1",
                "study_accession": f"{study_accession}",
            }
        ],
    )

    httpx_mock.add_response(
        url=f"{EMG_CONFIG.ena.portal_search_api}?"
        f"result=read_run"
        f"&query=%22%28study_accession={study_accession}%20OR%20secondary_study_accession={study_accession}%29%22"
        f"&limit=10000"
        f"&format=json"
        f"&fields=run_accession%2Csample_accession%2Csample_title%2Csecondary_sample_accession%2Cfastq_md5%2Cfastq_ftp%2Clibrary_layout%2Clibrary_strategy%2Clibrary_source%2Cscientific_name%2Chost_tax_id%2Chost_scientific_name%2Cinstrument_platform%2Cinstrument_model%2Clocation%2Clat%2Clon"
        f"&dataPortal=metagenome",
        match_headers={
            "Authorization": "Basic ZGNjX2Zha2U6bm90LWEtZGNjLXB3"
        },  # dcc_fake:not-a-dcc-pw
        json=[
            {
                "sample_accession": "SAMN01",
                "sample_title": "Wookie hair 1",
                "secondary_sample_accession": "SRS1",
                "run_accession": "SRR123456",
                "fastq_md5": "123;abc",
                "fastq_ftp": "ftp.dcc_private.example.org/vol/fastq/SRR123456/SRR123456_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR123456/SRR123456_2.fastq.gz",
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
            {
                "sample_accession": "SAMN02",
                "sample_title": "Wookie hair 2",
                "secondary_sample_accession": "SRS2",
                "run_accession": "SRR234567",
                "fastq_md5": "456;xyz",
                "fastq_ftp": "ftp.dcc_private.example.org/vol/fastq/SRR234567/SRR234567_1.fastq.gz;ftp.sra.example.org/vol/fastq/SRR234567/SRR234567_2.fastq.gz",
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

    ## Pretend that a human resumed the flow with the biome picker, and then with the assembler selector.
    def suspend_side_effect(wait_for_input=None, **kwargs):
        if wait_for_input.__name__ == "AssembleStudyInput":
            return assembly_study_input_mocker(
                biome=biome_choices["root.engineered"],
                assembler=AssemblerChoices.pipeline_default,
                webin_owner="Webin-1",
                watchers=[user_choices[admin_user.username]],
                wait_for_samplesheet_editing=False,
                library_strategy_policy=ENALibraryStrategyPolicy.ONLY_IF_CORRECT_IN_ENA,
                library_source_policy=ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME,
            )

    mock_suspend_flow_run.side_effect = suspend_side_effect

    samplesheet_hash = "xyz789"
    mock_queryset_hash_for_assemblies.return_value = samplesheet_hash

    assembly_folder = (
        Path(f"{EMG_CONFIG.slurm.default_workdir}")
        / Path(study_accession)
        / Path(
            f"{EMG_CONFIG.assembler.pipeline_name}_{EMG_CONFIG.assembler.pipeline_version}"
        )
        / Path(samplesheet_hash)
    )
    assembly_folder.mkdir(exist_ok=True, parents=True)

    with (assembly_folder / "assembled_runs.csv").open("w") as file:
        file.write("SRR123456,metaspades,3.15.5")

    with (assembly_folder / "qc_failed_runs.csv").open("w") as file:
        file.write("SRR234567,filter_ratio_threshold_exceeded")

    (
        assembly_folder
        / "PRJNA1/PRJNA1/SRR1234/SRR123456/assembly/metaspades/3.15.5/coverage/"
    ).mkdir(parents=True, exist_ok=True)

    with (
        assembly_folder
        / "PRJNA1/PRJNA1/SRR1234/SRR123456/assembly/metaspades/3.15.5/coverage/SRR123456_coverage.json"
    ).open("w") as file:
        json.dump({"coverage": 0.04760503915318373, "coverage_depth": 273.694}, file)

    ### RUN WORKFLOW ###
    assemble_study(accession, upload=False)

    ### DB OBJECTS WERE CREATED AS EXPECTED ###
    assert ena.models.Study.objects.count() == 1
    assert analyses.models.Study.public_objects.count() == 0  # no public study created
    assert analyses.models.Study.objects.count() == 1  # a private study created
    mgys: analyses.models.Study = analyses.models.Study.objects.select_related(
        "ena_study"
    ).first()
    assert mgys.is_private

    for assembly in mgys.assemblies_reads.filter(is_private=True):
        assert assembly.is_private

    shutil.rmtree(assembly_folder, ignore_errors=True)


@pytest.mark.django_db(transaction=True)
def test_assembly_statuses(prefect_harness, mgnify_assemblies):
    assembly = mgnify_assemblies[0]
    assert not any(assembly.status.values())

    # marking as failed should work
    mark_assembly_status(
        assembly, assembly.AssemblyStates.ASSEMBLY_FAILED, reason="It broke"
    )
    assembly.refresh_from_db()
    assert assembly.status[assembly.AssemblyStates.ASSEMBLY_FAILED]

    # making as complete later (perhaps a retry) should work, and can unset failed at same time
    mark_assembly_status(
        assembly,
        assembly.AssemblyStates.ASSEMBLY_COMPLETED,
        unset_statuses=[
            assembly.AssemblyStates.ASSEMBLY_FAILED,
            assembly.AssemblyStates.ASSEMBLY_BLOCKED,
        ],
    )
    assembly.refresh_from_db()

    assert not assembly.status[assembly.AssemblyStates.ASSEMBLY_FAILED]
    assert not assembly.status[assembly.AssemblyStates.ASSEMBLY_BLOCKED]
    assert assembly.status[assembly.AssemblyStates.ASSEMBLY_COMPLETED]

    # reason should have been updated too
    assert (
        assembly.status["assembly_failed_reason"]
        == "Explicitly unset when setting assembly_completed"
    )

    # reason should not have been updated for a status that was not previously set
    assert "assembly_blocked_reason" not in assembly.status


@pytest.mark.django_db(transaction=True)
def test_assembler_changed_in_samplesheet(
    prefect_harness,
    mgnify_assemblies,
    mock_job_process,
    mock_process_completion,
    top_level_biomes,
):
    # all assemblies should be initially metaspades, except one which was initially megahit
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact=analyses.models.Assembler.METASPADES
        ).count()
        > 1
    )
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact=analyses.models.Assembler.MEGAHIT
        ).count()
        == 1
    )

    study = mgnify_assemblies[0].reads_study
    study.biome = analyses.models.Biome.objects.first()
    study.save()

    samplesheets = make_samplesheets_for_runs_to_assemble(
        mgnify_study_accession=study.accession,
        assembler=mgnify_assemblies[0].assembler,
        output_dir=Path(EMG_CONFIG.slurm.default_workdir),
    )
    samplesheet: Path = samplesheets[0][
        0
    ]  # first samplesheet, path component of path,hash tuple
    assert samplesheet.exists()

    # edit samplesheet, change assembler
    with samplesheet.open("r") as ss_handle:
        ss = ss_handle.read()
    ss = ss.replace("metaspades", "megahit")
    with samplesheet.open("w") as ss_handle:
        ss_handle.write(ss)

    # run assembly on samplesheet
    # note that assembler arg will be metaspades
    ss_df = pd.read_csv(samplesheet)
    update_assemblers_and_contaminant_ref_of_assemblies_from_samplesheet(ss_df)

    # flow should have updated assemblies to have megahit assembler, as per edited samplesheet
    assert (
        analyses.models.Assembly.objects.filter(
            assembler__name__iexact=analyses.models.Assembler.MEGAHIT
        ).count()
        > 1
    )


@pytest.mark.django_db(transaction=True)
def test_assembler_is_changed_to_flye_for_longread(
    prefect_harness,
    raw_reads_mgnify_study,
    long_read_run,
    tmp_path,
    top_level_biomes,
    assemblers,
):
    assembly, _ = analyses.models.Assembly.objects.get_or_create_for_run_and_sample(
        run=long_read_run,
        sample=long_read_run.sample,
        reads_study=raw_reads_mgnify_study,
        ena_study=raw_reads_mgnify_study.ena_study,
        assembler=analyses.models.Assembler.get_latest(
            analyses.models.Assembler.METASPADES
        ),
        ena_accessions=[
            "ERZ_longreads",
        ],
    )

    human = analyses.models.Biome.objects.get(biome_name="Human")
    raw_reads_mgnify_study.biome = human
    raw_reads_mgnify_study.save()

    # flye memory
    analyses.models.ComputeResourceHeuristic.objects.create(
        assembler=analyses.models.Assembler.get_latest(analyses.models.Assembler.FLYE),
        biome=human,
        process=analyses.models.ComputeResourceHeuristic.ProcessTypes.ASSEMBLY,
        memory_gb=12.345,
    )

    # metaspades memory
    analyses.models.ComputeResourceHeuristic.objects.create(
        assembler=analyses.models.Assembler.get_latest(
            analyses.models.Assembler.METASPADES
        ),
        biome=human,
        process=analyses.models.ComputeResourceHeuristic.ProcessTypes.ASSEMBLY,
        memory_gb=5.678,
    )

    # megahit memory
    analyses.models.ComputeResourceHeuristic.objects.create(
        assembler=analyses.models.Assembler.get_latest(
            analyses.models.Assembler.MEGAHIT
        ),
        biome=human,
        process=analyses.models.ComputeResourceHeuristic.ProcessTypes.ASSEMBLY,
        memory_gb=3.456,
    )

    default_assembler = analyses.models.Assembler.get_latest(
        analyses.models.Assembler.assembler_default
    )
    megahit = analyses.models.Assembler.get_latest(analyses.models.Assembler.MEGAHIT)
    flye = analyses.models.Assembler.get_latest(analyses.models.Assembler.FLYE)

    # default assembler would be metaspades
    assert assembly.assembler == default_assembler

    # make samplesheet should change default to flye for this run
    ss, _ = make_samplesheet(
        raw_reads_mgnify_study, [assembly.pk], default_assembler, tmp_path
    )
    assembly.refresh_from_db()
    assert assembly.assembler == flye

    # flye should also be in the ss
    ss_content = ss.read_text()
    assert "flye" in ss_content
    # should now be using flye's memory heuristic
    assert "12.345" in ss_content

    # if we specified a non-default assembler (megahit) it should NOT be overwritten though
    ss, _ = make_samplesheet(
        raw_reads_mgnify_study,
        [assembly.pk],
        megahit,
        tmp_path,
        determine_suitable_assemblers=False,
    )
    assembly.refresh_from_db()
    # assembler should now be megahit too as it was overwritten
    assert assembly.assembler == megahit
    ss_content = ss.read_text()
    assert "megahit" in ss_content
    assert "3.456" in ss_content


@pytest.mark.django_db(transaction=True)
def test_reference_genome_selection(prefect_harness, mgnify_assemblies, caplog):
    study = analyses.models.Study.objects.first()

    ref = get_reference_genome(study)
    assert ref is None
    assert f"Found no run in {study} with host taxon info" in combine_caplog_records(
        caplog.records
    )
    caplog.clear()

    run = study.runs.first()
    run.metadata[analyses.models.Run.CommonMetadataKeys.HOST_TAX_ID] = (
        999  # not a support tax id
    )
    run.save()
    ref = get_reference_genome(study)
    assert ref is None
    assert f"Using run {run} for determining host" in combine_caplog_records(
        caplog.records
    )
    caplog.clear()

    run.metadata[analyses.models.Run.CommonMetadataKeys.HOST_TAX_ID] = 7460  # honeybee
    run.save()
    ref = get_reference_genome(study)
    assert ref.startswith("honeybee")

    run.metadata[analyses.models.Run.CommonMetadataKeys.HOST_TAX_ID] = None
    run.metadata[analyses.models.Run.CommonMetadataKeys.HOST_SCIENTIFIC_NAME] = (
        "Gallus gallus"  # chicken
    )
    run.save()
    ref = get_reference_genome(study)
    assert ref.startswith("chicken")


@flow
def _run_samplesheet_with_reports(
    tmp_path: Path,
    study: analyses.models.Study,
    qc_failed: dict[str, str],
    assembled_runs_csv_content: Optional[str] = None,
):
    run_accessions = sorted(
        {assembly.runs_label for assembly in study.assemblies_reads.all()}
    )
    samplesheet = tmp_path / "samplesheet.csv"
    pd.DataFrame(
        {
            "reads_accession": run_accessions,
            "assembler": ["metaspades"] * len(run_accessions),
        }
    ).to_csv(samplesheet, index=False)

    outdir = tmp_path / "out"
    outdir.mkdir(exist_ok=True)
    (outdir / "qc_failed_runs.csv").write_text(
        "\n".join(f"{run},{reason}" for run, reason in qc_failed.items())
    )
    if assembled_runs_csv_content is not None:
        (outdir / "assembled_runs.csv").write_text(assembled_runs_csv_content)

    run_assembler_for_samplesheet(
        study, samplesheet, "abc123", tmp_path / "work", outdir
    )
    return run_accessions


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("assembled_runs_csv_content", [None, ""])
def test_run_assembler_for_samplesheet_all_runs_qc_failed(
    prefect_harness,
    mgnify_assemblies,
    mock_job_process,
    mock_process_completion,
    tmp_path,
    assembled_runs_csv_content,
):
    """
    When every run fails pre-assembly QC, miassembler writes no (or an empty)
    assembled_runs.csv. This is a valid outcome and must not fail the flow.
    """
    study = mgnify_assemblies[0].reads_study
    run_accessions = {a.runs_label for a in study.assemblies_reads.all()}
    qc_failed = {run: "filter_ratio_threshold_exceeded" for run in run_accessions}

    _run_samplesheet_with_reports(
        tmp_path, study, qc_failed, assembled_runs_csv_content
    )

    for assembly in study.assemblies_reads.all():
        assert assembly.status[assembly.AssemblyStates.PRE_ASSEMBLY_QC_FAILED]
        assert (
            assembly.status["pre_assembly_qc_failed_reason"]
            == "filter_ratio_threshold_exceeded"
        )
        assert not assembly.status.get(assembly.AssemblyStates.ASSEMBLY_FAILED)


@pytest.mark.django_db(transaction=True)
def test_run_assembler_for_samplesheet_missing_assembled_runs_csv_not_all_qc_failed(
    prefect_harness,
    mgnify_assemblies,
    mock_job_process,
    mock_process_completion,
    tmp_path,
):
    """
    If assembled_runs.csv is missing and some runs are not accounted for by the QC
    report, the flow must still fail and every assembly in the samplesheet is marked
    as failed.
    """
    study = mgnify_assemblies[0].reads_study
    run_accessions = sorted({a.runs_label for a in study.assemblies_reads.all()})
    assert len(run_accessions) > 1
    qc_failed_run = run_accessions[0]

    with pytest.raises(Exception, match="Missing end of execution assembled runs csv"):
        _run_samplesheet_with_reports(
            tmp_path, study, {qc_failed_run: "filter_ratio_threshold_exceeded"}
        )

    for assembly in study.assemblies_reads.all():
        assert assembly.status[assembly.AssemblyStates.ASSEMBLY_FAILED]
        assert (
            assembly.status["assembly_failed_reason"]
            == f"The miassembler output is missing the {tmp_path / 'out' / 'assembled_runs.csv'} file."
        )


@pytest.mark.django_db(transaction=True)
def test_run_assembler_for_samplesheet_creates_assembler_from_report(
    prefect_harness,
    mgnify_assemblies,
    mock_job_process,
    mock_process_completion,
    tmp_path,
):
    """
    The assembler recorded on each assembly comes from assembled_runs.csv.
    If the reported assembler version is not yet in the database, it is created.
    """
    study = mgnify_assemblies[0].reads_study
    run_accessions = sorted({a.runs_label for a in study.assemblies_reads.all()})
    reported_name, reported_version = "megahit", "99.9.9"
    assert not analyses.models.Assembler.objects.filter(
        name=reported_name, version=reported_version
    ).exists()

    outdir = tmp_path / "out"
    for run_accession in run_accessions:
        coverage_dir = (
            miassembler_run_output_dir(outdir, study.ena_study.accession, run_accession)
            / "assembly"
            / reported_name
            / reported_version
            / "coverage"
        )
        coverage_dir.mkdir(parents=True)
        (coverage_dir / f"{run_accession}_coverage.json").write_text(
            json.dumps({"coverage": 0.5, "coverage_depth": 10.0})
        )

    _run_samplesheet_with_reports(
        tmp_path,
        study,
        {},
        "".join(
            f"{run},{reported_name},{reported_version}\n" for run in run_accessions
        ),
    )

    reported_assembler = analyses.models.Assembler.objects.get(
        name=reported_name, version=reported_version
    )
    for assembly in study.assemblies_reads.all():
        assert assembly.status[assembly.AssemblyStates.ASSEMBLY_COMPLETED]
        assert assembly.assembler == reported_assembler
        assert assembly.metadata["coverage"] == 0.5


@pytest.mark.django_db(transaction=True)
def test_assembler_process_failure_propagates(
    prefect_harness, mgnify_assemblies, tmp_path
):
    """Mark failed assemblies and propagate the process failure."""
    from workflows.prefect_utils.slurm_flow import (
        SubprocessFailedException,
    )

    error = SubprocessFailedException(123, 7)
    study = mgnify_assemblies[0].reads_study
    with patch(
        "workflows.flows.assemble_study_tasks.assemble_samplesheets.run_cluster_job",
        side_effect=error,
    ):
        with pytest.raises(type(error)):
            _run_samplesheet_with_reports(tmp_path, study, {})
    for assembly in study.assemblies_reads.all():
        assert assembly.status[assembly.AssemblyStates.ASSEMBLY_FAILED]
