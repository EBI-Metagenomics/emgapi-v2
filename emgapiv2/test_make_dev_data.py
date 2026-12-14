from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from django.conf import settings
from django.core.management import call_command
from django.utils import timezone

from analyses.models import Analysis, Biome, Run
from genomes.models import GenomeCatalogue, GenomeSearchIndex
from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas import AssemblyResultSchema, MapResultSchema
from workflows.flows.analyse_study_tasks.amplicon.import_completed_amplicon_analyses import (
    import_completed_analysis as import_completed_amplicon_analysis,
)
from workflows.flows.import_genomes_flow import import_genomes_flow
from workflows.prefect_utils.testing_utils import run_flow_and_capture_logs

OCEAN_CATALOGUE_ROOT = (
    Path(settings.EMG_CONFIG.genomes.results_directory_root) / "ocean-prokaryotes"
)
OCEAN_CATALOGUE_WEBSITE = OCEAN_CATALOGUE_ROOT / "v1.0/website"

DEV_SOURMASH_CATALOGUE_ID = "human-gut-prokaryotes"
DEV_SOURMASH_ARTIFACT_PATH = (
    "/app/sourmash-local/data/signatures/human-gut-v2-0/genomes_index.sbt.zip"
)


def seed_dev_searchable_sourmash_catalogue(top_level_biomes):
    catalogue, _ = GenomeCatalogue.objects.get_or_create(
        catalogue_id=DEV_SOURMASH_CATALOGUE_ID,
        defaults={
            "version": "1.0",
            "name": "Human Gut Prokaryotes",
            "description": "Tiny local sourmash-search catalogue for development.",
            "catalogue_biome_label": "Human Gut",
            "catalogue_type": GenomeCatalogue.PROK,
            "biome": top_level_biomes[3],
        },
    )
    GenomeSearchIndex.objects.update_or_create(
        catalogue=catalogue,
        backend=GenomeSearchIndex.Backend.SOURMASH,
        ksize=31,
        moltype="DNA",
        defaults={
            "status": GenomeSearchIndex.Status.ACTIVE,
            "is_active": True,
            "artifact_path": DEV_SOURMASH_ARTIFACT_PATH,
            "scaled": settings.EMG_CONFIG.sourmash.default_scaled,
            "genome_count": 1,
            "built_at": timezone.now(),
            "activated_at": timezone.now(),
        },
    )
    return catalogue


def seed_dev_runs_to_curate(study, sample):
    """
    Add enough runs to a study to exercise the run experiment type curation, which paginates and
    filters by experiment type. ENA's `OTHER` library strategy is what leaves runs with an unknown
    experiment type in real data, so those runs carry it in their metadata.

    :param study: MGnify study to add the runs to.
    :param sample: MGnify sample to attach the runs to.
    """
    runs_per_experiment_type = [
        (Run.ExperimentTypes.UNKNOWN, 100, "OTHER"),
        (Run.ExperimentTypes.UNKNOWN, 100, "WGS"),
        (Run.ExperimentTypes.METAGENOMIC, 200, "WGS"),
        (Run.ExperimentTypes.METATRANSCRIPTOMIC, 100, "RNA-Seq"),
        (Run.ExperimentTypes.AMPLICON, 100, "AMPLICON"),
    ]
    runs = []
    for experiment_type, run_count, library_strategy in runs_per_experiment_type:
        for _ in range(run_count):
            accession = f"SRR9{len(runs):06d}"
            runs.append(
                Run(
                    ena_accessions=[accession],
                    study=study,
                    ena_study=study.ena_study,
                    sample=sample,
                    experiment_type=experiment_type,
                    metadata={
                        "library_strategy": library_strategy,
                        Run.CommonMetadataKeys.FASTQ_FTPS: [
                            f"ftp://example.org/{accession}.fastq"
                        ],
                    },
                )
            )
    return Run.objects.bulk_create(runs)


@pytest.fixture
@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def amplicon_analysis_with_downloads(
    mock_run_deployment,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
):
    sample = raw_reads_mgnify_sample[0]
    study = raw_reads_mgnify_study
    mock_run_deployment.return_value = Mock(id="mock-flow-run-id")

    run = Run.objects.create(
        ena_accessions=["SRR1111111"],
        study=study,
        ena_study=study.ena_study,
        sample=sample,
        experiment_type=Run.ExperimentTypes.AMPLICON,
        metadata={
            Run.CommonMetadataKeys.FASTQ_FTPS: ["ftp://example.org/SRR1111111.fastq"]
        },
    )

    analysis = Analysis.objects.create(
        ena_study=study.ena_study,
        study=study,
        experiment_type=Run.ExperimentTypes.AMPLICON,
        sample=sample,
        run=run,
    )
    analysis.mark_status(analysis.AnalysisStates.ANALYSIS_COMPLETED)

    analysis.results_dir = "/app/data/tests/amplicon_v6_output/SRR1111111"
    analysis.metadata[analysis.KnownMetadataKeys.MARKER_GENE_SUMMARY] = {
        analysis.CLOSED_REFERENCE: {
            "marker_genes": {
                "ITS": {"Eukarya": {"read_count": 0, "majority_marker": False}},
                "LSU": {
                    "Archaea": {"read_count": 0, "majority_marker": False},
                    "Eukarya": {"read_count": 0, "majority_marker": False},
                    "Bacteria": {"read_count": 0, "majority_marker": False},
                },
                "SSU": {
                    "Archaea": {"read_count": 65, "majority_marker": True},
                    "Eukarya": {"read_count": 0, "majority_marker": True},
                    "Bacteria": {"read_count": 28655, "majority_marker": True},
                },
            }
        },
        analysis.ASV: {
            "amplified_regions": [
                {
                    "asv_count": 94,
                    "read_count": 16664,
                    "marker_gene": "16S",
                    "amplified_region": "V3-V4",
                }
            ]
        },
    }
    analysis.save()
    import_completed_amplicon_analysis(analysis)


@pytest.fixture
@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.run_deployment"
)
def assembly_analysis_with_downloads(mock_run_deployment, mgnify_assemblies_completed):
    assem = mgnify_assemblies_completed[0]
    assem.ena_accessions = [
        "ERZ857107"
    ]  # n.b. does not correspond to this run in real ena
    assem.save()

    study = assem.reads_study
    sample = assem.sample
    mock_run_deployment.return_value = Mock(id="mock-flow-run-id")

    analysis = Analysis.objects.create(
        ena_study=study.ena_study,
        study=study,
        experiment_type=Run.ExperimentTypes.ASSEMBLY,
        sample=sample,
        assembly=assem,
    )
    analysis.mark_status(analysis.AnalysisStates.ANALYSIS_COMPLETED)
    analysis.results_dir = "/app/data/tests/assembly_v6_output/ERP106708/ERZ857107"
    analysis.save()

    importer = AssemblyResultImporter(analysis)
    identifier = analysis.assembly.first_accession
    # The importer does not validate: validate first, as the import flows do
    for schema, base_path in (
        (AssemblyResultSchema(), Path(analysis.results_dir).parent),
        (MapResultSchema(), Path(analysis.results_dir).parent / "map"),
    ):
        schema.validate_results(base_path, identifier)
        importer.import_results(schema=schema, base_path=base_path)
    analysis.mark_status(analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED)


@pytest.fixture
def unpublished_genome_catalogue(prefect_harness, real_genome_catalogue_files):
    run_flow_and_capture_logs(
        import_genomes_flow,
        results_directory=str(OCEAN_CATALOGUE_ROOT / "v2.0"),
        catalogue_name="Ocean Prokaryotes",
        catalogue_version="2.0",
        gold_biome="root",
        pipeline_version="v3.0.0",
        catalogue_type="prokaryotes",
        catalogue_biome_label="Ocean",
        destination_dir_name="ocean-prokaryotes",
        catalogue_slug="ocean-prokaryotes-v2-0",
        run_release_tasks=False,
        release_third_party_data=False,
    )
    return GenomeCatalogue.objects.get(pk="ocean-prokaryotes-v2-0")


# TODO: currently unused as download data fixtures are missing
# @pytest.fixture
# @patch("workflows.flows.analyse_study_tasks.copy_v6_pipeline_results.move_data")
# def rawreads_analysis_with_downloads(
#     mock_copy_flow, raw_reads_mgnify_study, raw_reads_mgnify_sample
# ):
#     sample = raw_reads_mgnify_sample[0]
#     study = raw_reads_mgnify_study
#
#     run = Run.objects.create(
#         ena_accessions=["SRR1111111"],
#         study=study,
#         ena_study=study.ena_study,
#         sample=sample,
#         experiment_type=Run.ExperimentTypes.METAGENOMIC,
#         metadata={
#             Run.CommonMetadataKeys.FASTQ_FTPS: ["ftp://example.org/SRR1111111.fastq"]
#         },
#     )
#
#     analysis = Analysis.objects.create(
#         ena_study=study.ena_study,
#         study=study,
#         experiment_type=Run.ExperimentTypes.METAGENOMIC,
#         sample=sample,
#         run=run,
#     )
#     analysis.mark_status(analysis.AnalysisStates.ANALYSIS_COMPLETED)
#
#     analysis.results_dir = "/app/data/tests/rawreads_v6_output/SRR1111111"
#     analysis.metadata[analysis.KnownMetadataKeys.MARKER_GENE_SUMMARY] = {
#         analysis.TAXONOMIES: {
#             "marker_genes": {
#                 "MOTUS": {"Eukarya": {"read_count": 0, "majority_marker": False}},
#                 "LSU": {
#                     "Archaea": {"read_count": 0, "majority_marker": False},
#                     "Eukarya": {"read_count": 0, "majority_marker": False},
#                     "Bacteria": {"read_count": 0, "majority_marker": False},
#                 },
#                 "SSU": {
#                     "Archaea": {"read_count": 65, "majority_marker": True},
#                     "Eukarya": {"read_count": 0, "majority_marker": True},
#                     "Bacteria": {"read_count": 28655, "majority_marker": True},
#                 },
#             }
#         },
#         analysis.FUNCTIONAL_ANNOTATION: {
#             "amplified_regions": [
#                 {
#                     "asv_count": 94,
#                     "read_count": 16664,
#                     "marker_gene": "16S",
#                     "amplified_region": "V3-V4",
#                 }
#             ]
#         },
#     }
#     analysis.save()
#     import_completed_rawreads_analysis(analysis)


@pytest.mark.dev_data_maker
@pytest.mark.django_db(transaction=True)
def test_make_dev_data(
    top_level_biomes,
    assemblers,
    study_downloads,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies_completed,
    amplicon_analysis_with_downloads,
    assembly_analysis_with_downloads,
    raw_read_analyses,
    prefect_harness,
    geographic_locations,
    genome_catalogues,
    genomes,
    real_genome_catalogue_files,
    unpublished_genome_catalogue,
    private_analysis_with_download,
    private_study_with_download,
    super_study,
    publication,
    mgnify_sample_lots_of_metadata,
    mgnify_study_full_metadata,
    cog_categories_fixture,
    kegg_classes_fixture,
):
    """
    Stub test that just sets up fixtures and dumps them to JSON for using as dev data.
    """

    seed_dev_searchable_sourmash_catalogue(top_level_biomes)
    seed_dev_runs_to_curate(raw_reads_mgnify_study, raw_reads_mgnify_sample[0])

    assert raw_reads_mgnify_study.accession == "MGYS00000001"
    assert raw_reads_mgnify_study.runs.count() == 604  # 600 to curate, 4 from fixtures
    assert (
        raw_reads_mgnify_study.runs.filter(
            experiment_type=Run.ExperimentTypes.UNKNOWN
        ).count()
        == 200
    )
    assert Biome.objects.count() == 4
    assert GenomeSearchIndex.objects.filter(
        catalogue__catalogue_id=DEV_SOURMASH_CATALOGUE_ID,
        backend=GenomeSearchIndex.Backend.SOURMASH,
        status=GenomeSearchIndex.Status.ACTIVE,
        is_active=True,
    ).exists()

    call_command("refresh_study_features")
    raw_reads_mgnify_study.refresh_from_db()
    assert "AMPLI" in raw_reads_mgnify_study.features.experiment_types
    assert "ASSEM" in raw_reads_mgnify_study.features.experiment_types
    assert "V6" in raw_reads_mgnify_study.features.pipeline_versions

    call_command("dumpdata", "-o", "dev-db.json", "--indent", "2")
