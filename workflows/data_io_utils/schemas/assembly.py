from enum import Enum
from pathlib import Path
from typing import List

# Maybe we should put these in a separate schema with stuff
from mgnify_pipelines_toolkit.schemas.dataframes import (
    AntismashSummarySchema,
    GOSummarySchema,
    InterProSummarySchema,
    KEGGModulesSummarySchema,
    KOSummarySchema,
    PFAMSummarySchema,
    SanntisSummarySchema,
)
from pydantic import BaseModel, Field

from activate_django_first import EMG_CONFIG

import analyses.models
from analyses.base_models.with_downloads_models import (
    DownloadFileIndexFileMetadata,
    DownloadFileType,
    DownloadType,
)
from analyses.models import Analysis
from workflows.data_io_utils.file_rules.common_rules import (
    DirectoryExistsRule,
    FileExistsRule,
    FileIfExistsIsNotEmptyRule,
    FileIsNotEmptyRule,
)
from workflows.data_io_utils.file_rules.mgnify_v6_result_rules import (
    GlobOfTaxonomyFolderHasHtmlAndKronaTxtRule,
)

from .base import (
    DownloadFileMetadata,
    ImportConfig,
    PipelineDirectorySchema,
    PipelineFileSchema,
    PipelineResultSchema,
)

# TODO: move this to pipeline-versioned directory (very v6 specific)

# The RNA FASTA files of ASA, in rnas/: {identifier}_<category>.fasta.gz
RNA_CATEGORIES = {
    "SSU": "SSU rRNA",
    "LSU": "LSU rRNA",
    "5S": "5S rRNA",
    "5_8S": "5.8S rRNA",
    "other_ncRNA": "other non-coding RNA",
}


class AssemblyResultSchema(PipelineResultSchema):
    """
    Assembly pipeline result schema with a predefined structure.

    This class defines the complete schema for Assembly pipeline v6.1 results,
    including all expected directories and files.

    The schema also accepts v6 results: the directories and files that v6.1 added
    (for example ``rnas/``) are optional.
    """

    def __init__(self):
        """
        Initialize the Assembly pipeline result schema.

        Creates the complete schema definition for Assembly pipeline v6.1 results,
        including all expected directories and files with their validation rules.
        """
        # QC Directory
        qc_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.qc_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.qc_folder,
            validation_rules=[DirectoryExistsRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_filtered_contigs.fasta.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.FASTA,
                        download_type=DownloadType.QUALITY_CONTROL,
                        download_group="quality_control",
                        short_description="Filtered contigs FASTA file",
                        long_description="Filtered contigs FASTA file used in downstream pipelines",
                    ),
                    index_files=[
                        DownloadFileIndexFileMetadata(index_type="fai"),
                        DownloadFileIndexFileMetadata(index_type="gzi"),
                    ],
                ),
                PipelineFileSchema(
                    filename_template="{identifier}_quast_stats.tsv.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.QUALITY_CONTROL,
                        download_group="quality_control",
                        short_description="Assembly QC metrics",
                        long_description="Quality control metrics for the assembly",
                    ),
                ),
                PipelineFileSchema(
                    filename_template="multiqc_report.html",
                    validation_rules=[FileExistsRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.HTML,
                        download_type=DownloadType.QUALITY_CONTROL,
                        download_group="quality_control",
                        short_description="MultiQC quality control report",
                        long_description="MultiQC webpage showing quality control steps and metrics",
                    ),
                ),
            ],
        )

        # CDS Directory
        cds_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.cds_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.cds_folder,
            validation_rules=[DirectoryExistsRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_predicted_orf.ffn.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.FASTA,
                        download_type=DownloadType.CODING_SEQUENCES,
                        download_group=analyses.models.Analysis.CODING_SEQUENCES,
                        short_description="Predicted ORF nucleotide sequences",
                        long_description="Predicted ORF nucleotide sequences",
                    ),
                ),
                PipelineFileSchema(
                    filename_template="{identifier}_predicted_cds.faa.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.FASTA,
                        download_type=DownloadType.CODING_SEQUENCES,
                        download_group=analyses.models.Analysis.CODING_SEQUENCES,
                        short_description="Predicted CDS proteins",
                        long_description="Predicted CDS proteins",
                    ),
                ),
                PipelineFileSchema(
                    filename_template="{identifier}_predicted_cds.gff.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.GFF,
                        download_type=DownloadType.CODING_SEQUENCES,
                        download_group=analyses.models.Analysis.CODING_SEQUENCES,
                        short_description="Predicted CDS",
                        long_description="Predicted CDS annotations",
                    ),
                ),
            ],
        )

        # Taxonomy Directory
        taxonomy_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.taxonomy_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.taxonomy_folder,
            validation_rules=[DirectoryExistsRule],
            glob_rules=[GlobOfTaxonomyFolderHasHtmlAndKronaTxtRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_contigs_taxonomy.tsv.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.TAXONOMIC_ANALYSIS,
                        download_group="taxonomy",
                        short_description="Contig taxonomy table",
                        long_description="Taxonomic assignments for contigs",
                    ),
                ),
                PipelineFileSchema(
                    filename_template="{identifier}.krona.txt.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.TAXONOMIC_ANALYSIS,
                        download_group="taxonomy",
                        short_description="Krona taxonomy table",
                        long_description="Taxonomy table for Krona visualization",
                    ),
                ),
                PipelineFileSchema(
                    filename_template="{identifier}.html",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.HTML,
                        download_type=DownloadType.TAXONOMIC_ANALYSIS,
                        download_group="taxonomy",
                        short_description="Krona taxonomy visualization",
                        long_description="Interactive Krona taxonomy chart",
                    ),
                ),
            ],
        )

        # RNAs Directory (since v6.1)
        # The files are written by get_subunits (mgnify-pipelines-toolkit) in the EXTRACTCOORDS
        # module. ASA runs it without --separate-subunits-by-models, so the per-kingdom files
        # (e.g. *_SSU_rRNA_bacteria.RF00177.fasta.gz) are never made: there are only these five.
        rnas_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.rnas_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.rnas_folder,
            files=[
                PipelineFileSchema(
                    filename_template=f"{{identifier}}_{category}.fasta.gz",
                    validation_rules=[FileIfExistsIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.FASTA,
                        download_type=DownloadType.NON_CODING_RNAS,
                        download_group=analyses.models.Analysis.RNAS,
                        short_description=f"{description} sequences",
                        long_description=(
                            f"Sequences of the assembly contigs that match the {description} "
                            "Rfam covariance models"
                        ),
                    ),
                )
                for category, description in RNA_CATEGORIES.items()
            ],
        )

        # Functional Annotation Directory with subdirectories
        functional_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.functional_annotation_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.functional_annotation_folder,
            validation_rules=[DirectoryExistsRule],
            subdirectories=[
                # InterPro subdirectory
                PipelineDirectorySchema(
                    folder_name="interpro",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_interproscan.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.interpro",
                                short_description="InterProScan results",
                                long_description="InterProScan functional annotation results",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_interpro_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.interpro",
                                short_description="InterPro Identifier counts",
                                long_description="Table with counts for each InterPro identifier found",
                            ),
                            content_validator=InterProSummarySchema,
                            import_config=ImportConfig(
                                annotations_key=Analysis.INTERPROS,
                                import_as_records=True,
                            ),
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # Pfam subdirectory
                PipelineDirectorySchema(
                    folder_name="pfam",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_pfam_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.pfams",
                                short_description="Pfam accession counts",
                                long_description="Table with counts for each Pfam accession found",
                            ),
                            content_validator=PFAMSummarySchema,
                            import_config=ImportConfig(
                                annotations_key=Analysis.PFAMS,
                                import_as_records=True,
                            ),
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # GO subdirectory
                PipelineDirectorySchema(
                    folder_name="go",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_go_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.go_slims",
                                short_description="GO Term counts",
                                long_description="Table with counts for each Gene Ontology (GO) Term found",
                            ),
                            content_validator=GOSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_goslim_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.go_slims",
                                short_description="GO-Slim Term counts",
                                long_description="Table with counts for each Gene Ontology (GO)-Slim Term found",
                            ),
                            content_validator=GOSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # Rhea subdirectory
                PipelineDirectorySchema(
                    folder_name="rhea-reactions",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_proteins2rhea.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.rhea_reactions",
                                short_description="Rhea reaction counts",
                                long_description="Table with counts of each Rhea reaction found",
                            ),
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # EggNOG subdirectory
                PipelineDirectorySchema(
                    folder_name="eggnog",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_emapper_seed_orthologs.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.eggnog",
                                short_description="EggNOG seed orthologs",
                                long_description="EggNOG seed ortholog assignments",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_emapper_annotations.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.eggnog",
                                short_description="EggNOG annotations",
                                long_description="EggNOG functional annotations",
                            ),
                        ),
                    ],
                ),
                # KEGG subdirectory
                PipelineDirectorySchema(
                    folder_name="kegg",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_ko_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.kegg",
                                short_description="KEGG KO summary",
                                long_description="KEGG Orthology assignments summary",
                            ),
                            content_validator=KOSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                        # The raw KOfam hits are published since v6.1, so they are optional.
                        # The HMMER tables are space-separated, so the file type is "other".
                        PipelineFileSchema(
                            filename_template="{identifier}_ko_hits.tblout.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.kegg",
                                short_description="KOfam sequence hits",
                                long_description="HMMER sequence hits of the proteins to the KOfam profiles",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_ko_hits.domtblout.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.kegg",
                                short_description="KOfam domain hits",
                                long_description="HMMER domain hits of the proteins to the KOfam profiles.",
                            ),
                        ),
                    ],
                ),
                # dbCAN subdirectory
                PipelineDirectorySchema(
                    folder_name="dbcan",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_dbcan_cgc.gff.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.GFF,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.dbcan",
                                short_description="dbCAN CGC annotations",
                                long_description="dbCAN carbohydrate-active enzyme gene cluster annotations",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_dbcan_standard_out.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.dbcan",
                                short_description="dbCAN standard output",
                                long_description="dbCAN standard analysis output",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_dbcan_overview.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.dbcan",
                                short_description="dbCAN overview",
                                long_description="dbCAN analysis overview",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_dbcan_sub_hmm.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.dbcan",
                                short_description="dbCAN sub-HMM results",
                                long_description="dbCAN sub-HMM analysis results",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_dbcan_substrates.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.FUNCTIONAL_ANNOTATION}.dbcan",
                                short_description="dbCAN substrates",
                                long_description="dbCAN predicted substrates",
                            ),
                        ),
                    ],
                ),
            ],
        )

        # Pathways and Systems Directory with subdirectories
        pathways_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.pathways_systems_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.pathways_systems_folder,
            validation_rules=[DirectoryExistsRule],
            subdirectories=[
                # antiSMASH subdirectory
                PipelineDirectorySchema(
                    folder_name="antismash",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_antismash.gbk.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.antismash",
                                short_description="antiSMASH GenBank output",
                                long_description="antiSMASH biosynthetic gene cluster predictions in GenBank format",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_antismash.gff.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.GFF,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.antismash",
                                short_description="antiSMASH GFF output",
                                long_description="antiSMASH biosynthetic gene cluster predictions in GFF format",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_antismash_summary.tsv.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.antismash",
                                short_description="antiSMASH BGC counts",
                                long_description="Table with counts for each BGC found",
                            ),
                            content_validator=AntismashSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # SanntiS subdirectory
                PipelineDirectorySchema(
                    folder_name="sanntis",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_sanntis.gff.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.GFF,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.sanntis",
                                short_description="SanntiS GFF output",
                                long_description="SanntiS biosynthetic gene cluster predictions",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_sanntis_concatenated_summary.tsv.gz",
                            validation_rules=[FileIfExistsIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.sanntis",
                                short_description="SanntiS BGC counts",
                                long_description="Table with counts for each BGC found",
                            ),
                            content_validator=SanntisSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # Genome Properties subdirectory
                PipelineDirectorySchema(
                    folder_name="genome-properties",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_gp.json.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.genome_properties",
                                short_description="Genome Properties JSON",
                                long_description="Genome Properties results in JSON format",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_gp.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.genome_properties",
                                short_description="Genome Properties counts",
                                long_description="Table with counts for each Genome Property found",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_gp.txt.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.genome_properties",
                                short_description="Genome Properties text output",
                                long_description="Genome Properties results in text format",
                            ),
                        ),
                    ],
                ),
                # KEGG Modules subdirectory
                PipelineDirectorySchema(
                    folder_name="kegg-modules",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_kegg_modules_per_contigs.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.kegg_modules",
                                short_description="KEGG Modules per contig",
                                long_description="KEGG Modules found per contig",
                            ),
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_kegg_modules_summary.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.kegg_modules",
                                short_description="KEGG Modules counts",
                                long_description="Table with counts for each KEGG Module found",
                            ),
                            content_validator=KEGGModulesSummarySchema,
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                            ],
                        ),
                    ],
                ),
                # DRAM Distill subdirectory
                PipelineDirectorySchema(
                    folder_name="dram-distill",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema(
                            filename_template="{identifier}_dram.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.dram_distill",
                                short_description="DRAM Distill results",
                                long_description="Table with DRAM Distill results",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_dram.html.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.HTML,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.dram_distill",
                                short_description="DRAM Distill HTML report",
                                long_description="DRAM Distill HTML visualization",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_genome_stats.tsv.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.dram_distill",
                                short_description="DRAM genome statistics",
                                long_description="DRAM genome statistics table",
                            ),
                        ),
                        PipelineFileSchema(
                            filename_template="{identifier}_metabolism_summary.xlsx.gz",
                            validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.OTHER,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=f"{analyses.models.Analysis.PATHWAYS_AND_SYSTEMS}.dram_distill",
                                short_description="DRAM metabolism summary",
                                long_description="DRAM metabolism summary spreadsheet",
                            ),
                        ),
                    ],
                ),
            ],
        )

        # Annotation Summary Directory
        annotation_summary_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.assembly_analysis_pipeline.annotation_summary_folder,
            external_folder_name=EMG_CONFIG.assembly_analysis_pipeline.annotation_summary_folder,
            validation_rules=[DirectoryExistsRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_annotation_summary.gff.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.GFF,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group="annotation_summary",
                        short_description="Annotation summary GFF",
                        long_description="Comprehensive annotation summary in GFF format",
                    ),
                    index_files=[
                        DownloadFileIndexFileMetadata(index_type="gzi"),
                        DownloadFileIndexFileMetadata(index_type="csi"),
                    ],
                ),
            ],
        )

        # Initialize parent class
        super().__init__(
            pipeline_name="Assembly",
            pipeline_version="v6.1",
            directories=[
                qc_dir,
                cds_dir,
                taxonomy_dir,
                rnas_dir,
                functional_dir,
                pathways_dir,
                annotation_summary_dir,
            ],
        )


class StudySummary(BaseModel):
    """Schema for study summary files."""

    source: str = Field(..., description="Analysis source identifier")
    short_description: str
    long_description: str

    def matches_file(self, file_path: Path) -> bool:
        """
        Check if a file path matches this summary type.

        Expected pattern: {study_accession}_{source}_study_summary.tsv
        """
        return file_path.name.endswith(f"_{self.source}_study_summary.tsv")


class AssemblyStudySummary(Enum):
    """Registry of assembly study summary types."""

    TAXONOMY = StudySummary(
        source="taxonomy",
        short_description="Summary of the taxonomic assignments.",
        long_description="Summary of the taxonomic assignments across all assemblies in the study.",
    )
    KO = StudySummary(
        source="ko",
        short_description="Summary of the KEGG Orthology annotations.",
        long_description="Summary of the KEGG Orthology annotations across all assemblies in the study.",
    )
    ANTISMASH = StudySummary(
        source="antismash",
        short_description="Summary of the antiSMASH biosynthetic gene clusters.",
        long_description="Summary of the antiSMASH biosynthetic gene clusters across all assemblies in the study.",
    )
    GO = StudySummary(
        source="go",
        short_description="Summary of the GO annotations.",
        long_description="Summary of the GO annotations across all assemblies in the study.",
    )
    GOSLIM = StudySummary(
        source="goslim",
        short_description="Summary of the GO slim annotations.",
        long_description="Summary of the GO slim annotations across all assemblies in the study.",
    )
    PFAM = StudySummary(
        source="pfam",
        short_description="Summary of the Pfam protein families.",
        long_description="Summary of the Pfam protein families across all assemblies in the study.",
    )
    INTERPRO = StudySummary(
        source="interpro",
        short_description="Summary of the InterPro matches.",
        long_description="Summary of the InterPro matches across all assemblies in the study.",
    )
    KEGG_MODULES = StudySummary(
        source="kegg_modules",
        short_description="Summary of the KEGG modules.",
        long_description="Summary of the KEGG modules across all assemblies in the study.",
    )

    @classmethod
    def all_types(cls) -> List[StudySummary]:
        """Get all registered summary types."""
        return [member.value for member in cls]
