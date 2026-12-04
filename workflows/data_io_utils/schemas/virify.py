from pathlib import Path

from activate_django_first import EMG_CONFIG

import analyses.models
from analyses.base_models.with_downloads_models import (
    DownloadFileIndexFileMetadata,
    DownloadFileMetadata,
    DownloadFileType,
    DownloadType,
)
from workflows.data_io_utils.file_rules.common_rules import DirectoryExistsRule

from .base import (
    PipelineDirectorySchema,
    PipelineFileSchema,
    PipelineResultSchema,
)

# The final GFF of VIRify, in <final_folder>/gff/
VIRIFY_GFF_TEMPLATE = "{identifier}_virify.gff.gz"

# VIRify publishes one CheckV summary for each viral category that it finds
VIRAL_CATEGORIES = {
    "high_confidence_viral_contigs": "high confidence viral contigs",
    "low_confidence_viral_contigs": "low confidence viral contigs",
    "prophages": "prophages",
}


class VirifyResultSchema(PipelineResultSchema):
    """Custom VIRify result schema with dynamic file handling."""

    def __init__(self):
        """
        Initialize the VIRify pipeline result schema.

        Creates the schema definition for VIRify pipeline results with dynamic GFF file handling.

        The files of the detection tools, CheckV and the detection evidence are published since
        VIRify v4.1.0, so they are optional: results of earlier versions do not have them.
        """
        config = EMG_CONFIG.virify_pipeline
        predictions_group = f"{analyses.models.Analysis.VIRIFY}.predictions"
        predictions_folder = f"virify/{config.predictions_folder}"

        # Results of the viral detection tools (optional: since VIRify v4.1.0)
        predictions_dir = PipelineDirectorySchema(
            folder_name=config.predictions_folder,
            external_folder_name=predictions_folder,
            subdirectories=[
                PipelineDirectorySchema(
                    folder_name="virfinder",
                    external_folder_name=f"{predictions_folder}/virfinder",
                    files=[
                        PipelineFileSchema.optional(
                            filename_template="{identifier}_virfinder.tsv",
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=predictions_group,
                                short_description="VirFinder scores",
                                long_description="VirFinder viral prediction scores for each contig",
                            ),
                        ),
                    ],
                ),
                PipelineDirectorySchema(
                    folder_name="pprmeta",
                    external_folder_name=f"{predictions_folder}/pprmeta",
                    files=[
                        PipelineFileSchema.optional(
                            filename_template="{identifier}_pprmeta.csv",
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.CSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=predictions_group,
                                short_description="PPR-Meta predictions",
                                long_description=(
                                    "PPR-Meta phage, plasmid and chromosome predictions for each contig"
                                ),
                            ),
                        ),
                    ],
                ),
                PipelineDirectorySchema(
                    folder_name="virsorter2",
                    external_folder_name=f"{predictions_folder}/virsorter2",
                    files=[
                        PipelineFileSchema.optional(
                            filename_template="final-viral-score.tsv",
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=predictions_group,
                                short_description="VirSorter2 scores",
                                long_description="VirSorter2 viral scores of the predicted viral sequences",
                            ),
                        ),
                        PipelineFileSchema.optional(
                            filename_template="final-viral-boundary.tsv",
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=predictions_group,
                                short_description="VirSorter2 boundaries",
                                long_description="VirSorter2 boundaries of the predicted viral sequences",
                            ),
                        ),
                        PipelineFileSchema.optional(
                            filename_template="virsorter_metadata.tsv",
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.TSV,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=predictions_group,
                                short_description="VirSorter2 metadata",
                                long_description="VirSorter2 metadata of the predicted viral sequences",
                            ),
                        ),
                    ],
                ),
            ],
        )

        # CheckV quality summaries (optional: since VIRify v4.1.0, and only for the categories found)
        checkv_dir = PipelineDirectorySchema(
            folder_name=config.checkv_folder,
            external_folder_name=f"virify/{config.checkv_folder}",
            files=[
                PipelineFileSchema.optional(
                    filename_template=f"{category}_quality_summary.tsv",
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=f"{analyses.models.Analysis.VIRIFY}.checkv",
                        short_description=f"CheckV quality of {description}",
                        long_description=f"CheckV quality and completeness summary of the {description}",
                    ),
                )
                for category, description in VIRAL_CATEGORIES.items()
            ],
        )

        # Final results. 08-final has more files (e.g. contigs, annotation tables, plots):
        # only the detection evidence and the GFF are copied.
        final_folder = f"virify/{config.final_folder}"
        final_dir = PipelineDirectorySchema(
            folder_name=config.final_folder,
            external_folder_name=final_folder,
            validation_rules=[DirectoryExistsRule],
            copy_include_patterns=["/*_detection_evidence.tsv", "/gff/**"],
            files=[
                # Optional: since VIRify v4.1.0
                PipelineFileSchema.optional(
                    filename_template="{identifier}_detection_evidence.tsv",
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.VIRIFY,
                        short_description="Viral detection evidence",
                        long_description=(
                            "The evidence for the category of each viral sequence: the rule that set the "
                            "category, the calls that VIRify did not keep, and the VirFinder, PPR-Meta "
                            "and CheckV values"
                        ),
                    ),
                ),
            ],
            subdirectories=[
                PipelineDirectorySchema(
                    folder_name="gff",
                    external_folder_name=f"{final_folder}/gff",
                    validation_rules=[DirectoryExistsRule],
                    files=[
                        PipelineFileSchema.required(
                            filename_template=VIRIFY_GFF_TEMPLATE,
                            download_metadata=DownloadFileMetadata(
                                file_type=DownloadFileType.GFF,
                                download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                                download_group=analyses.models.Analysis.VIRIFY,
                                short_description="Viral annotations",
                                long_description="VIRify viral annotation in GFF format",
                            ),
                            index_files=[
                                DownloadFileIndexFileMetadata(index_type="gzi"),
                                DownloadFileIndexFileMetadata(index_type="csi"),
                            ],
                        ),
                    ],
                ),
            ],
        )

        # Initialize parent class
        super().__init__(
            pipeline_name="VIRify",
            pipeline_version=config.pipeline_git_revision,
            directories=[predictions_dir, checkv_dir, final_dir],
        )

    def has_results(self, base_path: Path, identifier: str) -> bool:
        # VIRify writes no final GFF when it finds no viral sequence, or when all the viral
        # categories lose their proteins (emg-viral-pipeline v4.1.0, workflows/virify.nf).
        gff = (
            base_path
            / identifier
            / EMG_CONFIG.virify_pipeline.final_gff_folder
            / VIRIFY_GFF_TEMPLATE.format(identifier=identifier)
        )
        return gff.exists()
