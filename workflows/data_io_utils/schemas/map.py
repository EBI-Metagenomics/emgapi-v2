from activate_django_first import EMG_CONFIG

import analyses.models
from analyses.base_models.with_downloads_models import (
    DownloadFileIndexFileMetadata,
    DownloadFileType,
    DownloadType,
)
from workflows.data_io_utils.file_rules.common_rules import (
    DirectoryExistsRule,
    FileExistsRule,
    FileIfExistsIsNotEmptyRule,
    FileIsNotEmptyRule,
)

from .base import (
    DownloadFileMetadata,
    PipelineDirectorySchema,
    PipelineFileSchema,
    PipelineResultSchema,
)


class MapResultSchema(PipelineResultSchema):
    """
    Mobilome Annotation Pipeline result schema.

    It is for the MAP v5.0.x results of the MGnify v6.1 assembly analysis
    (ASA 6.1.0, VIRify 4.1.x). The results of MAP v4.x are not supported.
    """

    def __init__(self):
        """
        Initialize the MAP pipeline result schema.

        Creates the schema definition for MAP pipeline results.
        """
        # The published MAP GFF is {identifier}_mobilome.gff.gz. It has every mobile genetic
        # element (MGE) of MAP and VIRify, with its flanking repeats: insertion_sequence,
        # inverted_repeat_element, integron, attC_site, conjugative_integron, direct_repeat,
        # plasmid, phage_plasmid, viral_sequence, prophage and compositional_outlier. It has no
        # ASA content. MAP sorts it by start within each contig, compresses it with bgzip and
        # indexes it (.csi and .gzi), so it can be a JBrowse track.
        #
        # MAP also writes the derived *_user_mobilome_{clean,extra,full}.gff.gz, which are not
        # published. They add the ASA CDS (proteins_gff in the MAP samplesheet) to the MGEs, with
        # the MGE type and the combined report summary_string as attributes. That data is already
        # in the ASA GFF, the mobilome GFF and the combined report.
        gff_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.map_pipeline.final_gff_folder,
            external_folder_name="mobilome-annotation/gff",
            validation_rules=[DirectoryExistsRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_mobilome.gff.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.GFF,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.MAP,
                        short_description="Mobilome annotations",
                        long_description=(
                            "Mobile genetic elements (insertion sequences, integrons, integrative "
                            "conjugative elements, plasmids, viral sequences, prophages and "
                            "compositional outliers) and their flanking repeats, in GFF format"
                        ),
                    ),
                    index_files=[
                        DownloadFileIndexFileMetadata(index_type="gzi"),
                        DownloadFileIndexFileMetadata(index_type="csi"),
                    ],
                ),
            ],
        )

        # The MAP results directory of the assembly. It also has the preprocessing/ and
        # prediction/ (raw tool results) folders, the mobilome FASTA and, in gff/, the
        # other GFFs (see above). These files are not copied.
        results_dir = PipelineDirectorySchema(
            folder_name=".",
            external_folder_name="mobilome-annotation",
            validation_rules=[DirectoryExistsRule],
            copy_include_patterns=[
                "/*_combined_report.tsv",
                "/*_discarded_mge.txt",
                "/*_overlap_report.txt",
                "/gff/*_mobilome.gff.gz",
                "/gff/*_mobilome.gff.gz.gzi",
                "/gff/*_mobilome.gff.gz.csi",
            ],
            files=[
                # Optional: MAP does not write it when PathoFact2 and the AMR tools find nothing
                PipelineFileSchema(
                    filename_template="{identifier}_combined_report.tsv",
                    validation_rules=[FileIfExistsIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.MAP,
                        short_description="Virulence, AMR, MGE and BGC report",
                        long_description=(
                            "One row for each protein with a virulence factor or an antimicrobial "
                            "resistance hit, with its mobile genetic element and biosynthetic gene "
                            "cluster, if any"
                        ),
                    ),
                ),
                # Always written. Empty when MAP discards no prediction (it has no header).
                PipelineFileSchema(
                    filename_template="{identifier}_discarded_mge.txt",
                    validation_rules=[FileExistsRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.MAP,
                        short_description="Discarded MGE predictions",
                        long_description=(
                            "Mobile genetic element predictions that are not in the mobilome GFF, "
                            "and the reason (shorter than 500 bp, no CDS, tRNAs in a compositional "
                            "outlier, or a compositional outlier that overlaps another element)"
                        ),
                    ),
                ),
                # Always written, with a header
                PipelineFileSchema(
                    filename_template="{identifier}_overlap_report.txt",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.TSV,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.MAP,
                        short_description="Overlapping MGEs",
                        long_description=(
                            "Long mobile genetic elements (integrons, integrative conjugative "
                            "elements, viral sequences and plasmids) on the same contig that overlap "
                            "by more than 1 kb. For information only: no prediction is discarded"
                        ),
                    ),
                ),
            ],
            subdirectories=[gff_dir],
        )

        # Initialize parent class
        super().__init__(
            pipeline_name="mobilome-annotation-pipeline",
            pipeline_version=EMG_CONFIG.map_pipeline.pipeline_git_revision,
            directories=[results_dir],
        )
