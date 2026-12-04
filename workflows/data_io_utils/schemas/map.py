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
        # The published MAP GFF is {identifier}_user_mobilome_extra.gff.gz. MAP builds it from
        # the mobilome GFF and the ASA proteins GFF (proteins_gff in the MAP samplesheet). It has:
        #
        # - Every mobile genetic element (MGE) of MAP and VIRify, with its flanking repeats:
        #   insertion_sequence, inverted_repeat_element, integron, attC_site,
        #   conjugative_integron, direct_repeat, plasmid, viral_sequence, prophage and
        #   compositional_outlier. These are the same features as in {identifier}_mobilome.gff.gz.
        # - Only the ASA CDS that are "passengers" (more than 90% of the CDS is inside an MGE on
        #   the same contig) AND have a new functional annotation from MAP: a VIRify `viphog` hit
        #   and/or a `pathofact2=<summary_string>` from the combined report.
        #
        # The passenger CDS lines are copied from the ASA GFF, so they keep their ASA attributes
        # (ID and the other ASA annotations). MAP adds these attributes to the end of each line:
        #   viphog, viphog_taxonomy   only when VIRify found a ViPhOG hit
        #   mobile_element_type       the MGE(s) of the passenger, comma-separated (e.g. the IS family)
        #   pathofact2                only when the protein is in the combined report
        #
        # It does not have the ASA CDS outside MGEs, or the passenger CDS without a MAP annotation:
        # those are in the ASA GFF. MAP also writes *_user_mobilome_clean.gff.gz (all passengers)
        # and *_user_mobilome_full.gff.gz (all the ASA CDS), which are not published.
        #
        # This is a short-term choice. {identifier}_mobilome.gff.gz has only the MGEs (no ASA
        # content), but MAP v5 writes it with gzip, not bgzip, and does not index it, so it cannot
        # be a JBrowse track. When MAP indexes that file, publish it instead of this one.
        gff_dir = PipelineDirectorySchema(
            folder_name=EMG_CONFIG.map_pipeline.final_gff_folder,
            external_folder_name="mobilome-annotation/gff",
            validation_rules=[DirectoryExistsRule],
            files=[
                PipelineFileSchema(
                    filename_template="{identifier}_user_mobilome_extra.gff.gz",
                    validation_rules=[FileExistsRule, FileIsNotEmptyRule],
                    download_metadata=DownloadFileMetadata(
                        file_type=DownloadFileType.GFF,
                        download_type=DownloadType.FUNCTIONAL_ANALYSIS,
                        download_group=analyses.models.Analysis.MAP,
                        short_description="Mobilome annotations",
                        long_description=(
                            "Mobile genetic elements (insertion sequences, integrons, integrative "
                            "conjugative elements, plasmids, viral sequences, prophages and "
                            "compositional outliers) and their flanking repeats, in GFF format. "
                            "It also has the CDS inside a mobile genetic element that have a ViPhOG "
                            "or a virulence or AMR annotation"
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
                "/gff/*_user_mobilome_extra.gff.gz",
                "/gff/*_user_mobilome_extra.gff.gz.gzi",
                "/gff/*_user_mobilome_extra.gff.gz.csi",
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
