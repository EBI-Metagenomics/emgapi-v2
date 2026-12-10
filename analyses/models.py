from __future__ import annotations

import logging
import os
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import ClassVar, Literal, NamedTuple, Optional, Union

from aenum import extend_enum
from db_file_storage.model_utils import delete_file, delete_file_if_needed
from django.conf import settings
from django.contrib.postgres.indexes import GinIndex
from django.core.exceptions import MultipleObjectsReturned, ObjectDoesNotExist
from django.core.files.storage import storages
from django.db import models
from django.db.models import Count, Func, JSONField, Q, Value
from django.db.models.signals import post_save
from django.dispatch import receiver
from django.utils.text import Truncator
from django_ltree.models import TreeModel
from pydantic import BaseModel, ConfigDict, Field

import ena.models
from analyses.base_models.base_models import (
    DbStoredFileField,
    ENADerivedManager,
    ENADerivedModel,
    InferredMetadataMixin,
    PrivacyFilterManagerMixin,
    TimeStampedModel,
    VisibilityControlledModel,
)
from analyses.base_models.mgnify_accessioned_models import MGnifyAccessionField
from analyses.base_models.with_downloads_models import WithDownloadsModel
from analyses.base_models.with_experiment_type_models import WithExperimentTypeModel
from analyses.base_models.with_status_models import SelectByStatusManagerMixin
from analyses.base_models.with_watchers_models import WithWatchersModel
from analyses.pipeline_versions import is_v6_family
from emgapiv2.config import normalise_mgnify_pipeline_version
from emgapiv2.enum_utils import DjangoChoicesCompatibleStrEnum, FutureStrEnum
from emgapiv2.model_manager_mixins import SuppressionFilterManagerMixin
from emgapiv2.model_utils import (
    JSONFieldWithSchema,
    SuppressionFollowingForeignKey,
    SuppressionFollowingManyToManyField,
    SuppressionFollowingRelation,
)
from workflows.ena_utils.ena_accession_matching import (
    ENA_ASSEMBLY_ACCESSION_REGEX,
    INSDC_BIOSAMPLE_ACCESSION_REGEX,
    INSDC_STUDY_ACCESSION_REGEX,
)
from workflows.ena_utils.ena_policies import (
    COMMONLY_INCORRECT_LIBRARY_SOURCE,
    METAGENOME_SCIENTIFIC_NAME,
    ENALibrarySourcePolicy,
    ENALibraryStrategyPolicy,
)
from workflows.ena_utils.read_run import ENAReadRunFields
from workflows.ena_utils.sample import ENASampleFields

# Some models associated with MGnify Analyses (MGYS, MGYA etc).


logger = logging.getLogger(__name__)


class Biome(TreeModel):
    biome_name = models.CharField(max_length=255)

    def __str__(self):
        return self.pretty_lineage

    @property
    def pretty_lineage(self):
        return ":".join(self.ancestors().values_list("biome_name", flat=True))

    @property
    def descendants_count(self):
        return self.descendants().count()

    @staticmethod
    def lineage_to_path(lineage: str) -> str:
        """
        E.g. "root:Host-associated:Human:Digestive system:estómago" -> root.host-associated.human.digestive_system:estmago
        :param lineage: Lineage string in colon-separated form.
        :return: Lineage as a dot-separated path suitable for a postgres ltree field (alphanumeric and _ only, nospaced)
        """
        ascii_lower = lineage.encode("ascii", "ignore").decode("ascii").lower()
        dot_separated = ascii_lower.replace(":", ".")
        underscore_punctuated = (
            dot_separated.replace(" ", "_")
            .replace("(", "_")
            .replace(")", "_")
            .replace("-", "_")
            .replace("__", "_")
            .strip("_.")
        )
        path = re.sub(r"[^a-zA-Z0-9._]", "", underscore_punctuated)
        return ".".join(label.strip("_") for label in path.split("."))


class StudyManager(ENADerivedManager):
    def get_or_create_for_ena_study(self, ena_study_accession):
        logger.info(f"Will get/create MGnify study for {ena_study_accession}")
        try:
            ena_study = ena.models.Study.objects.get(
                Q(accession=ena_study_accession)
                | Q(additional_accessions__icontains=ena_study_accession)
            )
            logger.debug(f"Got {ena_study}")
        except (MultipleObjectsReturned, ObjectDoesNotExist):
            logger.error(
                f"Problem getting ENA study {ena_study_accession} from ENA models DB. "
                f"The ENA Study needs to have been fetched from ENA APIs first."
            )
            raise
        study, _ = Study.objects.get_or_create(
            ena_study=ena_study,
            title=ena_study.title,
            defaults={"is_private": ena_study.is_private},
        )
        study.inherit_accessions_from_related_ena_object("ena_study")
        return study


class NotSuppressedStudyManager(SuppressionFilterManagerMixin, StudyManager): ...


class PublicStudyManager(PrivacyFilterManagerMixin, StudyManager):
    """
    A custom manager that filters out private studies by default.
    """

    pass


class Study(
    InferredMetadataMixin,
    ENADerivedModel,
    WithDownloadsModel,
    TimeStampedModel,
    WithWatchersModel,
):
    objects: ClassVar[ENADerivedManager[Study]] = StudyManager()
    objects_not_suppressed = NotSuppressedStudyManager()
    public_objects = PublicStudyManager()

    PREFERRED_ENA_ACCESSION_REGEX = INSDC_STUDY_ACCESSION_REGEX
    DOWNLOAD_PARENT_IDENTIFIER_ATTR = "accession"
    ALLOWED_DOWNLOAD_GROUP_PREFIXES = ["study_summary"]

    id = models.AutoField(primary_key=True)
    accession = MGnifyAccessionField(
        accession_prefix="MGYS", accession_length=8, db_index=True
    )
    ena_study = models.ForeignKey(
        ena.models.Study,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="analyses_studies",
    )
    metadata = models.JSONField(default=dict, blank=True)
    biome = models.ForeignKey(Biome, on_delete=models.CASCADE, null=True, blank=True)

    class StudyFeatures(BaseModel):
        """
        Pydantic schema for storing a feature set of a study in JSON.
        """

        model_config = ConfigDict(extra="allow")

        has_prev6_analyses: bool = Field(False)
        has_v6_analyses: bool = Field(False)
        experiment_types: list[str] = Field(default_factory=list)
        pipeline_versions: list[str] = Field(default_factory=list)

    features: StudyFeatures = JSONFieldWithSchema(
        schema=StudyFeatures, default=StudyFeatures
    )

    title = models.CharField(max_length=4000)  # same max as ENA DB
    results_dir = models.CharField(max_length=256, null=True, blank=True)
    external_results_dir = models.CharField(max_length=256, null=True, blank=True)

    def __str__(self):
        return self.accession

    def refresh_features(self) -> None:
        """Save study features from ready, unsuppressed analyses."""
        analyses = self.analyses.filter(is_ready=True, is_suppressed=False)
        states = list(
            analyses.order_by()
            .values_list("experiment_type", "pipeline_version")
            .distinct()
        )
        self.features.experiment_types = sorted({state[0] for state in states})
        self.features.pipeline_versions = sorted({state[1] for state in states})
        self.features.has_v6_analyses = any(
            is_v6_family(version) for version in self.features.pipeline_versions
        )
        self.save(update_fields=["features", "updated_at"])

    @property
    def results_dir_path(self) -> Path:
        return Path(self.results_dir)

    def set_results_dir_default(self):
        """
        This method checks if the `results_dir` attribute is not set. If so, it will
        initialize `results_dir` to a default value based on the `ena_study.accession`
        and the pre-configured `default_workdir`. The method then creates the directory
        if it does not already exist and saves the updated state.
        """
        # TODO: This needs to be refactored
        # This feels like it probably belongs elsewhere, though exactly where depends on what odd case
        # we're trying to catch? Should it be a migration? Or a management command we run after
        # certain bad things happen? Or somewhere in the flows?
        if not self.results_dir:
            self.results_dir = (
                Path(settings.EMG_CONFIG.slurm.default_workdir)
                / f"{self.ena_study.accession}"
            )
            logger.info(f"Setting {self}'s results_dir to default {self.results_dir}")
            self.results_dir.mkdir(parents=True, exist_ok=True)
            self.save()

    class Meta:
        verbose_name_plural = "studies"

        indexes = [
            GinIndex(name="idx_study_ena_accessions_gin", fields=["ena_accessions"]),
            GinIndex(
                fields=["features"]
            ),  # Faster selection of studies with e.g. a certain pipeline version
            GinIndex(
                name="idx_study_title_trgm",
                fields=["title"],
                opclasses=["gin_trgm_ops"],
            ),
            # Fast fulltext (ish) search on the study title.
        ]


class NotSuppressedSampleManager(SuppressionFilterManagerMixin, ENADerivedManager): ...


class PublicSampleManager(PrivacyFilterManagerMixin, ENADerivedManager):
    """
    Manager for public samples, i.e. those not marked as private / pre-publication in ENA.
    This manager's queryset prefetches the self-referential related_samples (e.g. virtual samples, derived samples etc)
    since ENA's /links endpoint (the source of truth for related_samples) does not support auth.
    Consequently, private samples never have related_samples.
    Source: https://www.ebi.ac.uk/ena/portal/api/v2.0/doc checked on 2026-02-24
    """

    def get_queryset(self, *args, **kwargs):
        return super().get_queryset(*args, **kwargs).prefetch_related("related_samples")


class Sample(InferredMetadataMixin, ENADerivedModel, TimeStampedModel):
    PREFERRED_ENA_ACCESSION_REGEX = INSDC_BIOSAMPLE_ACCESSION_REGEX
    CommonMetadataKeys = ENASampleFields

    objects: ClassVar[ENADerivedManager[Sample]] = ENADerivedManager()
    objects_not_suppressed = NotSuppressedSampleManager()
    public_objects = PublicSampleManager()

    id = models.AutoField(primary_key=True)
    ena_sample = models.ForeignKey(
        ena.models.Sample, on_delete=models.CASCADE, related_name="analyses_samples"
    )
    biome = models.ForeignKey(Biome, on_delete=models.CASCADE, null=True, blank=True)
    studies = models.ManyToManyField(Study, related_name="samples")

    metadata = models.JSONField(default=dict, blank=True)

    sample_title = models.GeneratedField(
        expression=Func(
            Value("sample_title"),
            function="jsonb_extract_path_text",
            template="(jsonb_extract_path_text(metadata, %(expressions)s))",
        ),
        output_field=models.TextField(),
        db_persist=True,
        null=True,
        blank=True,
    )

    related_samples = models.ManyToManyField(
        "self",
        through="SampleRelatedSample",
        through_fields=("declaring_sample", "related_sample"),
        symmetrical=False,
        related_name="inversely_related_samples",
        blank=True,
    )

    def is_virtual_sample(self) -> bool:
        """
        A virtual sample is a sample entirely composed of other samples.
        Typically, this is a sample registered to represent a co-assembly source sample.
        """
        return (
            self.related_samples.exists()
            and not self.related_samples.exclude(
                relation_type=SampleRelatedSample.RelatedTypes.COMPOSED_OF
            ).exists()
        )

    def __str__(self):
        return f"Sample {self.id}: {self.ena_sample}"

    class Meta:
        indexes = [
            GinIndex(name="idx_sample_ena_accessions_gin", fields=["ena_accessions"]),
            GinIndex(
                name="idx_sample_title_trgm",
                fields=["sample_title"],
                opclasses=["gin_trgm_ops"],
            ),
            # Fast fulltext (ish) search on the sample name.
        ]


class SampleRelatedSample(models.Model):
    declaring_sample = models.ForeignKey(
        Sample,
        on_delete=models.CASCADE,
        related_name="declared_sample_related_samples",
        help_text="The sample that declares the relationship to the related_sample.",
    )
    related_sample = models.ForeignKey(
        Sample,
        on_delete=models.CASCADE,
        related_name="inferred_sample_related_samples",
        help_text="The sample that is related to the declaring_sample.",
    )

    class RelatedTypes(DjangoChoicesCompatibleStrEnum):
        DERIVED_FROM = "derived_from"
        SAME_AS = "same_as"
        SYMBIONT_OF = "symbiont_of"
        COMPOSED_OF = "composed_of"
        # from the ENA portal docs, field description of related_sample_accession

    relation_type = models.CharField(
        max_length=32, blank=False, choices=RelatedTypes.as_choices()
    )

    class Meta:
        constraints = [
            # prevent duplicates
            models.UniqueConstraint(
                fields=["declaring_sample", "related_sample"],
                name="unique_sample_relationships",
            ),
            # prevent Sample pointing to itself
            models.CheckConstraint(
                check=~models.Q(declaring_sample=models.F("related_sample")),
                name="no_self_relations",
            ),
        ]

    def __str__(self):
        return f"{self.pk}: {self.declaring_sample} is {self.relation_type} {self.related_sample}"


class NotSuppressedRunManager(SuppressionFilterManagerMixin, ENADerivedManager): ...


class PublicRunManager(PrivacyFilterManagerMixin, models.Manager): ...


class Run(
    InferredMetadataMixin, TimeStampedModel, ENADerivedModel, WithExperimentTypeModel
):
    CommonMetadataKeys = ENAReadRunFields
    extend_enum(
        CommonMetadataKeys, "FASTQ_FTPS", "fastq_ftps"
    ),  # plural convention mismatch to ENA; TODO
    extend_enum(
        CommonMetadataKeys, "INFERRED_LIBRARY_LAYOUT", "inferred_library_layout"
    )

    class InstrumentPlatformKeys:
        BGISEQ = "BGISEQ"
        DNBSEQ = "DNBSEQ"
        ILLUMINA = "ILLUMINA"
        OXFORD_NANOPORE = "OXFORD_NANOPORE"
        PACBIO_SMRT = "PACBIO_SMRT"
        ION_TORRENT = "ION_TORRENT"

    objects: ClassVar[ENADerivedManager[Run]] = ENADerivedManager()
    objects_not_suppressed = NotSuppressedRunManager()
    public_objects = PublicRunManager()

    id = models.AutoField(primary_key=True)
    metadata = models.JSONField(default=dict, blank=True)
    study = models.ForeignKey(Study, on_delete=models.CASCADE, related_name="runs")
    sample = SuppressionFollowingForeignKey(
        Sample, on_delete=models.CASCADE, related_name="runs"
    )

    @property
    def instrument_platform(self) -> str | None:
        return self.metadata.get(self.CommonMetadataKeys.INSTRUMENT_PLATFORM)

    @property
    def instrument_model(self) -> str | None:
        return self.metadata.get(self.CommonMetadataKeys.INSTRUMENT_MODEL)

    @property
    def latest_analysis(self) -> "Analysis":
        latest_analysis: Analysis = self.analyses.order_by("-updated_at").first()
        return latest_analysis

    @property
    def latest_analysis_status(self) -> dict["Analysis.AnalysisStates", bool]:
        latest_analysis: Analysis = self.latest_analysis
        return latest_analysis.status

    def set_experiment_type_by_metadata(
        self,
        ena_library_strategy: str,
        ena_library_source: str,
        ena_scientific_name: str = "",
        library_strategy_policy: ENALibraryStrategyPolicy = ENALibraryStrategyPolicy.ONLY_IF_CORRECT_IN_ENA,
        library_source_policy: ENALibrarySourcePolicy = ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME,
        expected_experiment_type: Run.ExperimentTypes | None = None,
    ):
        """
        Sets the experiment type based on provided metadata, with consideration for
        library strategy and source policies. This function assigns a corresponding
        experiment type considering ENA metadata and policies for overriding and
        correcting library sources or strategies.

        :param ena_library_strategy: The ENA library strategy provided in the metadata.
        :param ena_library_source: The ENA library source provided in the metadata.
        :param ena_scientific_name: The scientific name associated with the data, which may e.g. include "metagenome".
        :param library_strategy_policy: Policy for how to handle ENA library strategy
            data. The default behaviour is that no overriding of ENA metadata will happen.
        :param library_source_policy: Policy governing how to interpret or override
            the ENA library source data. The Default behaviour overrides genomic sources
            in cases involving metagenomic scientific names.
        :param expected_experiment_type: The expected experiment type to directly
            override metadata-based determination when the library strategy policy
            allows overriding.
        :return: None
        """
        ALLOWED_WHOLE_GENOME_LIBRARY_STRATEGIES = ["wgs", "wga"]
        ALLOWED_AMPLICON_LIBRARY_STRATEGIES = ["amplicon"]

        ena_library_source = ena_library_source.upper()
        ena_library_strategy = ena_library_strategy.lower()
        ena_scientific_name = ena_scientific_name.lower()

        is_metagenomic_source = ena_library_source == "METAGENOMIC"
        is_metatranscriptomic_source = ena_library_source == "METATRANSCRIPTOMIC"

        if library_source_policy == ENALibrarySourcePolicy.OVERRIDE_ALL_TO_METAGENOMIC:
            is_metagenomic_source = True
        elif (
            library_source_policy
            == ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME
            and ena_library_source in COMMONLY_INCORRECT_LIBRARY_SOURCE
        ):
            if METAGENOME_SCIENTIFIC_NAME in ena_scientific_name:
                is_metagenomic_source = True

        if library_strategy_policy == ENALibraryStrategyPolicy.OVERRIDE_ALL:
            if expected_experiment_type is None:
                raise ValueError(
                    "expected_experiment_type is required when library_strategy_policy is OVERRIDE_ALL"
                )
            self.experiment_type = expected_experiment_type
            self.save()
            return

        if ena_library_strategy == "rna-seq" and (
            is_metagenomic_source or is_metatranscriptomic_source
        ):
            self.experiment_type = Run.ExperimentTypes.METATRANSCRIPTOMIC
        elif (
            ena_library_strategy in ALLOWED_WHOLE_GENOME_LIBRARY_STRATEGIES
            and is_metatranscriptomic_source
        ):
            self.experiment_type = Run.ExperimentTypes.METATRANSCRIPTOMIC
        elif (
            ena_library_strategy in ALLOWED_WHOLE_GENOME_LIBRARY_STRATEGIES
            and is_metagenomic_source
        ):
            self.experiment_type = Run.ExperimentTypes.METAGENOMIC
        elif (
            ena_library_strategy in ALLOWED_AMPLICON_LIBRARY_STRATEGIES
            and is_metagenomic_source
        ):
            self.experiment_type = Run.ExperimentTypes.AMPLICON
        else:
            self.experiment_type = Run.ExperimentTypes.UNKNOWN
        self.save()

    def __str__(self):
        return f"Run {self.id}: {self.first_accession}"

    class Meta:
        indexes = [
            GinIndex(name="idx_run_ena_accessions_gin", fields=["ena_accessions"]),
        ]


class Assembler(TimeStampedModel):
    METASPADES = "metaspades"
    MEGAHIT = "megahit"
    SPADES = "spades"
    FLYE = "flye"

    NAME_CHOICES = [
        (METASPADES, "MetaSPAdes"),
        (MEGAHIT, "MEGAHIT"),
        (SPADES, "SPAdes"),
        (FLYE, "Flye"),
    ]

    assembler_default: ClassVar[str] = METASPADES

    name = models.CharField(max_length=20, null=True, blank=True, choices=NAME_CHOICES)
    version = models.CharField(max_length=20)

    def save(self, *args, **kwargs):
        self.clean()
        super().save(*args, **kwargs)

    _AssemblerName = Literal["metaspades", "megahit", "spades", "flye"]

    @classmethod
    def get_latest(cls, assembler_name: _AssemblerName):
        return (
            cls.objects.filter(name__iexact=assembler_name).order_by("-version").first()
        )

    def __str__(self):
        return f"{self.name} {self.version}" if self.version is not None else self.name


class AssemblyManager(SelectByStatusManagerMixin, ENADerivedManager):
    def get_queryset(self):
        return super().get_queryset().prefetch_related("runs")

    def create_for_runs_and_sample(self, runs: list[Run], sample: Sample, **kwargs):
        obj = self.create(**kwargs, sample=sample)
        obj.runs.set(runs)
        return obj

    def get_or_create_for_run_and_sample(
        self, run: Run, sample: Sample, defaults: dict = None, **kwargs
    ):
        defaults = defaults or {}
        try:
            return (
                self.filter(sample=sample, runs=run, **kwargs)
                .annotate(run_count=Count("runs", distinct=True))
                .get(
                    run_count=1
                ),  # to not much coassemblies including this run *amongst others*
                False,
            )
        except self.model.DoesNotExist:
            return (
                self.create_for_runs_and_sample([run], sample, **kwargs, **defaults),
                True,
            )


class NotSuppressedAssemblyManager(SuppressionFilterManagerMixin, AssemblyManager): ...


class PublicAssemblyManager(PrivacyFilterManagerMixin, AssemblyManager): ...


class Assembly(InferredMetadataMixin, TimeStampedModel, ENADerivedModel):
    objects: ClassVar[ENADerivedManager[Assembly]] = AssemblyManager()
    objects_not_suppressed = NotSuppressedAssemblyManager()
    public_objects = PublicAssemblyManager()

    PREFERRED_ENA_ACCESSION_REGEX = ENA_ASSEMBLY_ACCESSION_REGEX

    dir = models.CharField(max_length=200, null=True, blank=True)
    runs = SuppressionFollowingManyToManyField(
        Run, related_name="assemblies", blank=True
    )
    sample = SuppressionFollowingForeignKey(
        Sample,
        on_delete=models.CASCADE,
        related_name="assemblies",
        null=True,
        blank=True,
    )  # note that the sample may include `related_samples`, if this is a co-assembly pointing at a virtual sample

    # raw reads study that was used as the resource for assembly
    reads_study = models.ForeignKey(
        Study,
        on_delete=models.CASCADE,
        related_name="assemblies_reads",
        null=True,
        blank=True,
    )
    # TPA study that was created to submit assemblies
    assembly_study = models.ForeignKey(
        Study,
        on_delete=models.CASCADE,
        related_name="assemblies_assembly",
        null=True,
        blank=True,
    )
    assembler = models.ForeignKey(
        Assembler,
        on_delete=models.CASCADE,
        related_name="assemblies",
        null=True,
        blank=True,
    )

    class CommonMetadataKeys:
        COVERAGE = "coverage"
        COVERAGE_DEPTH = "coverage_depth"
        N_CONTIGS = "n_contigs"
        CONTAMINANT_REFERENCE = "contaminant_reference"

    metadata = JSONField(default=dict, db_index=True, blank=True)

    class AssemblyStates(FutureStrEnum):
        ENA_METADATA_SANITY_CHECK_FAILED = "ena_metadata_sanity_check_failed"
        ENA_DATA_QC_CHECK_FAILED = "ena_data_qc_check_failed"
        ASSEMBLY_STARTED = "assembly_started"
        PRE_ASSEMBLY_QC_FAILED = "pre_assembly_qc_failed"
        POST_ASSEMBLY_QC_FAILED = "post_assembly_qc_failed"
        ASSEMBLY_FAILED = "assembly_failed"
        ASSEMBLY_COMPLETED = "assembly_completed"
        ASSEMBLY_BLOCKED = "assembly_blocked"
        ASSEMBLY_UPLOADED = "assembly_uploaded"
        ASSEMBLY_UPLOAD_FAILED = "assembly_upload_failed"
        ASSEMBLY_UPLOAD_BLOCKED = "assembly_upload_blocked"

        @classmethod
        def default_status(cls):
            return {
                cls.ASSEMBLY_STARTED: False,
                cls.PRE_ASSEMBLY_QC_FAILED: False,
                cls.ASSEMBLY_FAILED: False,
                cls.ASSEMBLY_COMPLETED: False,
                cls.ASSEMBLY_BLOCKED: False,
                cls.ASSEMBLY_UPLOADED: False,
                cls.ASSEMBLY_UPLOAD_FAILED: False,
                cls.ASSEMBLY_UPLOAD_BLOCKED: False,
            }

    status = models.JSONField(
        default=AssemblyStates.default_status, null=True, blank=True
    )

    def mark_status(
        self, status: AssemblyStates, set_status_as: bool = True, reason: str = None
    ):
        """Updates the assembly's status. If a reason is provided, it will be saved as '{status}_reason'."""
        self.status[status] = set_status_as
        if reason:
            self.status[f"{status}_reason"] = reason
        self.save()

    def add_erz_accession(self, erz_accession):
        if erz_accession not in self.ena_accessions:
            self.ena_accessions.append(erz_accession)
            return self.save()

    @property
    def runs_label(self) -> str:
        """
        A convenience name for the run(s) of this assembly, e.g. for use in dir names during assembling.
        :return: String representation of the run(s) of this assembly (or just this assembly's ID if there are no runs).
        """
        # not using values_list as first_accession is a python property
        return (
            ",".join([run.first_accession for run in self.runs.all()])
            if self.runs.exists()
            else self.pk
        )

    @property
    def dir_with_miassembler_suffix(self):
        # MIAssembler outputs to a specific dir pattern inside the run's assembly/ies folder.
        assembler = self.assembler
        return (
            Path(self.dir)
            / Path("assembly")
            / Path(assembler.name.lower())
            / Path(assembler.version)
        )

    def update_coverage_metadata_from_report(
        self, coverage_report: Mapping[str, str | float | None]
    ) -> None:
        """
        Update coverage metadata from parsed MIAssembler coverage JSON values.
        """
        required_keys = [
            self.CommonMetadataKeys.COVERAGE,
            self.CommonMetadataKeys.COVERAGE_DEPTH,
        ]
        self.populate_metadata_from_json(
            coverage_report,
            required_keys=required_keys,
        )

    def determine_suitable_assembler(self, save: bool = True) -> Assembler:
        """
        Pick an Assembler for this assembly based on its Run metadata.
        Always returns the latest version of chosen assembler.

        # PACBIO_SMRT and OXFORD_NANOPORE - flye
        # SE platform ION_TORRENT         - spades
        # other SE                        - megahit
        # all the rest (mostly illumina)  - metaspades
        :param save: Whether to set the Assembler as self.assembler
        :return: The Assembler object determined for this assembly.
        """
        first_run = self.runs.first()
        first_run_metadata = first_run.metadata_preferring_inferred
        SINGLE_END_LIBRARY_LAYOUT = "SINGLE"

        # Default is metaspades
        assembler = Assembler.get_latest(Assembler.METASPADES)

        if first_run_metadata.get(Run.CommonMetadataKeys.INSTRUMENT_PLATFORM) in {
            Run.InstrumentPlatformKeys.PACBIO_SMRT,
            Run.InstrumentPlatformKeys.OXFORD_NANOPORE,
        }:
            # Long read platforms
            assembler = Assembler.get_latest(Assembler.FLYE)
        else:
            # Short read platforms
            if (
                first_run_metadata.get(Run.CommonMetadataKeys.LIBRARY_LAYOUT)
                == SINGLE_END_LIBRARY_LAYOUT
                and first_run_metadata.get(Run.CommonMetadataKeys.INSTRUMENT_PLATFORM)
                == Run.InstrumentPlatformKeys.ION_TORRENT
            ):
                # Single end ION Torrent
                assembler = Assembler.get_latest(Assembler.SPADES)
            elif (
                first_run_metadata.get(Run.CommonMetadataKeys.LIBRARY_LAYOUT)
                == SINGLE_END_LIBRARY_LAYOUT
            ):
                # Single end non-ion-torrent
                assembler = Assembler.get_latest(Assembler.MEGAHIT)

        if save:
            self.assembler = assembler
            self.save()
        logger.info(f"Determined assembler for assembly {self} to be {assembler}")
        return assembler

    class Meta:
        verbose_name_plural = "Assemblies"
        constraints = [
            models.CheckConstraint(
                condition=Q(reads_study__isnull=False)
                | Q(assembly_study__isnull=False),
                name="at_least_one_study_present",
            )
        ]
        indexes = [
            GinIndex(name="idx_assembly_ena_acc_gin", fields=["ena_accessions"]),
        ]
        ordering = ["id"]

    def __str__(self):
        return f"Assembly {self.id} | {self.first_accession or 'unaccessioned'}"


class AssemblyAnalysisRequest(TimeStampedModel):
    class AssemblyAnalysisStates:
        REQUEST_RECEIVED = "request_received"
        STUDY_FETCHED = "study_fetched"
        ASSEMBLY_STARTED = "assembly_started"
        ASSEMBLY_COMPLETED = "assembly_completed"
        ANALYSIS_STARTED = "analysis_started"
        ANALYSIS_COMPLETED = "analysis_completed"

        @classmethod
        def default_status(cls):
            return {
                cls.REQUEST_RECEIVED: True,
                cls.STUDY_FETCHED: False,
                cls.ASSEMBLY_STARTED: False,
                cls.ASSEMBLY_COMPLETED: False,
                cls.ANALYSIS_STARTED: False,
                cls.ANALYSIS_COMPLETED: False,
            }

    class RequestMetadata:
        STUDY_ACCESSION = "study_accession"
        FLOW_RUN_ID = "flow_run_id"

        @classmethod
        def default_metadata(cls):
            return {cls.STUDY_ACCESSION: None, cls.FLOW_RUN_ID: None}

    requestor = models.CharField(max_length=20)
    status = models.JSONField(
        default=AssemblyAnalysisStates.default_status, null=True, blank=True
    )
    study = models.ForeignKey(Study, on_delete=models.CASCADE, null=True, blank=True)
    request_metadata = models.JSONField(
        default=RequestMetadata.default_metadata, null=True, blank=True
    )

    @property
    def requested_study(self):
        return self.request_metadata.get(self.RequestMetadata.STUDY_ACCESSION)

    @property
    def flow_run_link(self):
        return f"{os.getenv('PREFECT_API_URL')}/flow-runs/flow-run/{self.request_metadata.get(self.RequestMetadata.FLOW_RUN_ID)}"

    def __str__(self):
        return f"AssemblyAnalysisRequest {self.pk}: {self.requested_study}"

    def mark_status(self, status: AssemblyAnalysisStates, set_status_as: bool = True):
        self.status[status] = set_status_as
        return self.save()


class ComputeResourceHeuristic(TimeStampedModel):
    """
    Model for heuristics like how much memory is needed to assemble a certain biome with a certain assembler.
    """

    # process type for when the heuristic should be used
    class ProcessTypes(models.TextChoices):
        ASSEMBLY = "ASSEM", "Assembly"

    process = models.CharField(
        choices=ProcessTypes, max_length=5, null=True, blank=True
    )

    # relationships used for selecting heuristic value
    biome = models.ForeignKey(Biome, on_delete=models.CASCADE, null=True, blank=True)
    assembler = models.ForeignKey(
        Assembler, on_delete=models.CASCADE, null=True, blank=True
    )

    # heuristic values
    memory_gb = models.FloatField(null=True, blank=True)

    def __str__(self):
        if self.process == self.ProcessTypes.ASSEMBLY:
            return f"ComputeResourceHeuristic {self.id} (Use {self.memory_gb:.0f} GB to assemble {self.biome} with {self.assembler})"
        else:
            return f"ComputeResourceHeuristic {self.id} ({self.process})"


class AnalysisManagerDeferringAnnotations(SelectByStatusManagerMixin, models.Manager):
    """
    The annotations field is a potentially large JSONB field.
    Defer it by default, since most queries don't need to transfer this large dataset.
    """

    def get_queryset(self):
        return super().get_queryset().defer("annotations")


class AnalysisManagerIncludingAnnotations(SelectByStatusManagerMixin, models.Manager):
    def get_queryset(self):
        return super().get_queryset()


class NotSuppressedAnalysisManager(
    SuppressionFilterManagerMixin, AnalysisManagerDeferringAnnotations
): ...


class NotSuppressedAnalysisManagerIncludingAnnotations(
    SuppressionFilterManagerMixin, AnalysisManagerIncludingAnnotations
): ...


class PublicAnalysisManager(
    PrivacyFilterManagerMixin, AnalysisManagerDeferringAnnotations
):
    """
    A custom manager that filters out private analyses by default.
    """

    def get_queryset(self, *args, **kwargs):
        return super().get_queryset(*args, **kwargs).filter(is_ready=True)


class PublicAnalysisManagerIncludingAnnotations(
    PrivacyFilterManagerMixin, AnalysisManagerIncludingAnnotations
):
    """
    A custom manager that includes annotations but still filters out private analyses by default.
    """

    pass


# PROTOTYPE: fabricated for the proteins app. The analyses app owns this type.
class PredictedGenesFiles(NamedTuple):
    """The gene prediction outputs of an assembly analysis, or of a gene calling."""

    proteins: Path  # protein FASTA (FAA)
    genes: Path  # GFF of the predicted genes
    contigs: Path  # contig FASTA that the genes are on
    # TSV of the contig renames (original, renamed), if known
    contig_map: Path | None = None


# PROTOTYPE: fabricated for the proteins app. The analyses app owns these gene callers.
# Each gene caller of a pipeline version, and whether its FASTA headers carry a partial= flag.
GeneCallers = dict[str, bool]
V6_GENE_CALLERS: GeneCallers = {"Pyrodigal": True, "FragGeneScanRS": False}


class Analysis(
    InferredMetadataMixin,
    TimeStampedModel,
    VisibilityControlledModel,
    WithDownloadsModel,
    WithExperimentTypeModel,
):
    objects = AnalysisManagerDeferringAnnotations()
    objects_not_suppressed = NotSuppressedAnalysisManager()
    objects_and_annotations = NotSuppressedAnalysisManagerIncludingAnnotations()

    public_objects = PublicAnalysisManager()
    public_objects_and_annotations = PublicAnalysisManagerIncludingAnnotations()

    DOWNLOAD_PARENT_IDENTIFIER_ATTR = "accession"

    id = models.AutoField(primary_key=True)
    is_ready = models.GeneratedField(
        expression=Func(
            Value("analysis_annotations_imported"),
            function="jsonb_extract_path_text",
            template="(jsonb_extract_path_text(status, %(expressions)s)::boolean)",
        ),
        output_field=models.BooleanField(),
        db_persist=True,
    )

    accession = MGnifyAccessionField(accession_prefix="MGYA", accession_length=8)

    study = SuppressionFollowingForeignKey(
        Study, on_delete=models.CASCADE, to_field="accession", related_name="analyses"
    )
    results_dir = models.CharField(max_length=256, null=True, blank=True)
    external_results_dir = models.CharField(max_length=256, null=True, blank=True)
    sample = SuppressionFollowingForeignKey(
        Sample, on_delete=models.CASCADE, related_name="analyses"
    )
    run = SuppressionFollowingForeignKey(
        Run, on_delete=models.CASCADE, null=True, blank=True, related_name="analyses"
    )
    assembly = SuppressionFollowingForeignKey(
        Assembly,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="analyses",
    )
    is_suppressed = models.BooleanField(default=False)

    # TODO: remove all of the abandoned annotations JSON fields and associated logic from this model
    PFAMS = "pfams"
    INTERPROS = "interpros"

    QC = "quality_control"
    TAXONOMY = "taxonomy"

    # AMPLICON
    PRIMER_IDENTIFICATION = "primer_identification"
    TAXONOMIES = "taxonomies"
    CLOSED_REFERENCE = "closed_reference"
    ASV = "asv"

    AMPLICON_DOWNLOAD_GROUPS = [
        QC,
        TAXONOMY,
        PRIMER_IDENTIFICATION,
        f"{TAXONOMIES}.closed_reference.",
        f"{TAXONOMIES}.asv.",
        ASV,
    ]

    # ASA
    CODING_SEQUENCES = "coding_sequences"
    RNAS = "rnas"
    FUNCTIONAL_ANNOTATION = "functional_annotation"
    PATHWAYS_AND_SYSTEMS = "pathways_and_systems"
    ANNOTATION_SUMMARY = "annotation_summary"
    VIRIFY = "virify"
    MAP = "mobilome_annotation_pipeline"

    VIRIFY_DOWNLOAD_GROUPS = [VIRIFY]
    MAP_DOWNLOAD_GROUPS = [MAP]

    ASA_DOWNLOAD_GROUPS = [
        PFAMS,  # review this one
        QC,
        TAXONOMY,  # do we need this one too?
        TAXONOMIES,
        ANNOTATION_SUMMARY,
        CODING_SEQUENCES,
        RNAS,
        FUNCTIONAL_ANNOTATION,
        PATHWAYS_AND_SYSTEMS,
    ]

    ALLOWED_DOWNLOAD_GROUP_PREFIXES = (
        [
            "all",  # catch-all for legacy
        ]
        + AMPLICON_DOWNLOAD_GROUPS
        + ASA_DOWNLOAD_GROUPS
        + VIRIFY_DOWNLOAD_GROUPS
        + MAP_DOWNLOAD_GROUPS
    )

    class TaxonomySources(FutureStrEnum):
        SSU: str = "ssu"
        LSU: str = "lsu"
        MOTUS: str = "motus"
        ITS_ONE_DB: str = "its_one_db"
        UNITE: str = "unite"
        PR2: str = "pr2"
        DADA2_SILVA: str = "dada2_silva"
        DADA2_PR2: str = "dada2_pr2"
        UNIREF: str = "uniref"

    TAXONOMIES_SSU = f"{TAXONOMIES}__{TaxonomySources.SSU}"
    TAXONOMIES_LSU = f"{TAXONOMIES}__{TaxonomySources.LSU}"
    TAXONOMIES_ITS_ONE_DB = f"{TAXONOMIES}__{TaxonomySources.ITS_ONE_DB}"
    TAXONOMIES_UNITE = f"{TAXONOMIES}__{TaxonomySources.UNITE}"
    TAXONOMIES_PR2 = f"{TAXONOMIES}__{TaxonomySources.PR2}"
    TAXONOMIES_DADA2_SILVA = f"{TAXONOMIES}__{TaxonomySources.DADA2_SILVA}"
    TAXONOMIES_DADA2_PR2 = f"{TAXONOMIES}__{TaxonomySources.DADA2_PR2}"
    TAXONOMIES_UNIREF = f"{TAXONOMIES}__{TaxonomySources.UNIREF}"

    class FunctionalSources(FutureStrEnum):
        PFAM: str = "pfam"

    @staticmethod
    def default_annotations():
        return {
            Analysis.TAXONOMIES: [],
            Analysis.PFAMS: [],
            Analysis.INTERPROS: [],
        }

    # TODO: These fields are part of a previous and abandoned idea of storing annotations and qc in json fields
    annotations = models.JSONField(default=default_annotations.__func__)
    quality_control = models.JSONField(default=dict, blank=True)

    class KnownMetadataKeys:
        MARKER_GENE_SUMMARY = "marker_gene_summary"  # for amplicon analyses

    metadata = models.JSONField(default=dict, blank=True)

    class PipelineVersions(models.TextChoices):
        v1 = "V1", "v1.0"
        v2 = "V2", "v2.0"
        v3 = "V3", "v3.0"
        v4 = "V4", "v4.0"
        v4_1 = "V4.1", "v4.1"
        v5 = "V5", "v5.0"
        v6 = "V6", "v6.0"
        v6_1 = "V6.1", "v6.1"
        v6_2 = "V6.2", "v6.2"

    pipeline_version = models.CharField(
        choices=PipelineVersions, max_length=5, default=PipelineVersions.v6
    )

    @classmethod
    def pipeline_version_from_config(
        cls, pipeline_version: str
    ) -> "Analysis.PipelineVersions":
        return cls.PipelineVersions(
            normalise_mgnify_pipeline_version(pipeline_version).upper()
        )

    class AnalysisStates(FutureStrEnum):
        # TODO: this is pipeline specific - I think we need to move elsewhere or refactor (mbc)
        # One idea is to strictly keyed high level generic state (even fewer than this set),
        # and then a freely-keyed one for the pipeline specifics.
        # Maybe using something similar to Prefect's StateType
        ANALYSIS_STARTED = "analysis_started"
        ANALYSIS_COMPLETED = "analysis_completed"
        ANALYSIS_BLOCKED = "analysis_blocked"
        ANALYSIS_FAILED = "analysis_failed"
        ANALYSIS_QC_FAILED = "analysis_qc_failed"
        ANALYSIS_POST_SANITY_CHECK_FAILED = "analysis_post_sanity_check_failed"
        ANALYSIS_ANNOTATIONS_IMPORTED = "analysis_annotations_imported"

        @classmethod
        def default_status(cls):
            return {
                cls.ANALYSIS_STARTED: False,
                cls.ANALYSIS_QC_FAILED: False,
                cls.ANALYSIS_COMPLETED: False,
                cls.ANALYSIS_BLOCKED: False,
                cls.ANALYSIS_FAILED: False,
                cls.ANALYSIS_ANNOTATIONS_IMPORTED: False,
            }

    status = models.JSONField(
        default=AnalysisStates.default_status, null=True, blank=True
    )

    def mark_status(
        self,
        status: AnalysisStates,
        set_status_as: bool = True,
        reason: str = None,
        save: bool = True,
    ):
        self.status[status] = set_status_as
        if reason:
            self.status[f"{status}_reason"] = reason
        if save:
            return self.save()
        return self

    @property
    def assembly_or_run(self) -> Union[Assembly, Run]:
        return self.assembly or self.run

    @property
    def raw_runs(self) -> Iterable[Run]:  # potentially >1, because of co-assemblies
        return self.assembly.runs if self.assembly else [self.run]

    # PROTOTYPE: fabricated for the proteins app. The analyses app owns these methods.
    # The analyses app team must review them, and can change their names and behaviour.

    @property
    def pipeline_major_minor(self) -> str:
        """major.minor of the pipeline version: "V6.1" -> "6.1", "V5" -> "5.0"."""
        return self.PipelineVersions(self.pipeline_version).label.removeprefix("v")

    def predicted_genes_files(self) -> PredictedGenesFiles:
        """The protein FASTA, the GFF and the contigs of this assembly analysis.

        Read from the external results dir: results_dir is a slurm workdir, which is cleaned periodically.

        :return: The paths of the files.
        :raises NotImplementedError: When the pipeline version has no rule yet.
        :raises ValueError: When the results haven't been copied to the external results dir.
        """
        if self.pipeline_version in {
            self.PipelineVersions.v6,
            self.PipelineVersions.v6_1,
            self.PipelineVersions.v6_2,
        }:
            if not self.external_results_dir:
                raise ValueError(f"{self} has no external results dir")
            config = settings.EMG_CONFIG.assembly_analysis_pipeline
            erz = self.assembly.first_accession
            root = (
                settings.EMG_CONFIG.slurm.private_results_dir
                if self.is_private
                else settings.EMG_CONFIG.slurm.ftp_results_dir
            )
            results = Path(root) / self.external_results_dir
            return PredictedGenesFiles(
                proteins=results / config.cds_folder / f"{erz}_predicted_cds.faa.gz",
                genes=results / config.cds_folder / f"{erz}_predicted_cds.gff.gz",
                contigs=results / config.qc_folder / f"{erz}_filtered_contigs.fasta.gz",
            )
        # TODO (analyses app): older pipeline versions. Find the files in self.downloads_as_objects
        # (by alias), relative to where the legacy results are.
        raise NotImplementedError(
            f"No predicted genes files for pipeline version {self.pipeline_version}"
        )

    def inherit_experiment_type(self):
        prev_experiment_type = f"{self.experiment_type}"
        if self.assembly:
            self.experiment_type = self.ExperimentTypes.ASSEMBLY
            # TODO: long reads and hybrids
        if self.run:
            self.experiment_type = (
                self.run.experiment_type or self.ExperimentTypes.UNKNOWN
            )
        if prev_experiment_type != self.experiment_type:
            self.save()

    class Meta:
        verbose_name_plural = "Analyses"

        indexes = [
            models.Index(
                name="idx_ready_and_not_suppressed",  # API queries might want this index for default queries
                fields=["is_ready", "is_suppressed"],
                condition=models.Q(is_ready=True, is_suppressed=False),
            )
        ]

    def __str__(self):
        return f"{self.accession} ({self.pipeline_version} {self.experiment_type})"


@receiver(post_save, sender=Analysis)
def on_analysis_saved(sender, instance: Analysis, created, **kwargs):
    """
    Whenever an Analysis is saved, determine its experiment type based on the runs/assemblies it is associated with.
    """
    if instance.experiment_type in [None, "", instance.ExperimentTypes.UNKNOWN]:
        instance.inherit_experiment_type()


@receiver(post_save)
def on_suppression_source_saved(sender, instance, **kwargs):
    if hasattr(instance, "is_suppressed"):
        SuppressionFollowingRelation.propagate_from(instance)


class AnalysedContig(TimeStampedModel):
    analysis = models.ForeignKey(Analysis, on_delete=models.CASCADE)
    contig_id = models.CharField(max_length=255)
    coverage = models.FloatField()
    length = models.IntegerField()

    PFAMS = "pfams"
    KEGGS = "keggs"
    INTERPROS = "interpros"
    COGS = "cogs"
    GOS = "gos"
    ANTISMASH_GENE_CLUSTERS = "antismash_gene_clusters"

    @staticmethod
    def default_annotations():
        return {
            AnalysedContig.PFAMS: [],
            AnalysedContig.KEGGS: [],
            AnalysedContig.INTERPROS: [],
            AnalysedContig.COGS: [],
            AnalysedContig.GOS: [],
            AnalysedContig.ANTISMASH_GENE_CLUSTERS: [],
        }

    annotations = models.JSONField(default=default_annotations.__func__)


class SuperStudyImage(DbStoredFileField): ...


class SuperStudy(TimeStampedModel):
    slug = models.SlugField(unique=True, primary_key=True)
    title = models.CharField(max_length=255)
    description = models.TextField(blank=True)
    studies = models.ManyToManyField(
        Study, related_name="super_studies", through="SuperStudyStudy"
    )
    genome_catalogues = models.ManyToManyField(
        "genomes.GenomeCatalogue",
        related_name="super_studies",
        through="SuperStudyGenomeCatalogue",
    )
    # genome_catalogues #TODO
    logo = models.ImageField(
        upload_to="analyses.SuperStudyImage/bytes/filename/mimetype",
        blank=True,
        null=True,
        storage=storages["fieldfiles"],
    )

    class Meta:
        verbose_name_plural = "super studies"

    def save(self, *args, **kwargs):
        delete_file_if_needed(self, "logo")
        super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        super().delete(*args, **kwargs)
        delete_file(self, "logo")

    def __str__(self):
        return self.pk


class SuperStudyStudy(TimeStampedModel):
    study = models.ForeignKey(Study, on_delete=models.CASCADE)
    super_study = models.ForeignKey(SuperStudy, on_delete=models.CASCADE)
    is_flagship = models.BooleanField(default=True)

    class Meta:
        verbose_name = "Study in Super Study"
        verbose_name_plural = "Studies in Super Study"
        unique_together = (("study", "super_study"),)

    def __str__(self):
        return f"SuperStudyStudy {self.pk}: {self.study} in {self.super_study}"


class SuperStudyGenomeCatalogue(TimeStampedModel):
    genome_catalogue = models.ForeignKey(
        "genomes.GenomeCatalogue", on_delete=models.CASCADE
    )
    super_study = models.ForeignKey(SuperStudy, on_delete=models.CASCADE)

    class Meta:
        verbose_name = "Genome Catalogue in Super Study"
        verbose_name_plural = "Genome Catalogues in Super Study"
        unique_together = (("genome_catalogue", "super_study"),)

    def __str__(self):
        return f"SuperStudyGenomeCatalogue {self.pk}: {self.genome_catalogue} in {self.super_study}"


class StudyPublication(TimeStampedModel):
    study = models.ForeignKey(Study, on_delete=models.CASCADE)
    publication = models.ForeignKey("Publication", on_delete=models.CASCADE)


class Publication(TimeStampedModel):
    """
    Model for scientific publications related to studies.
    """

    pubmed_id = models.IntegerField(primary_key=True)
    title = models.CharField(max_length=740)
    published_year = models.SmallIntegerField(null=True, blank=True)

    class PublicationMetadata(BaseModel):
        """
        Pydantic schema for storing additional publication metadata in JSON.
        """

        authors: Optional[str] = Field(None)
        doi: Optional[str] = Field(None)
        isbn: Optional[str] = Field(None)
        iso_journal: Optional[str] = Field(None)
        pubmed_central_id: Optional[int] = Field(None)
        volume: Optional[str] = Field(None)
        pub_type: Optional[str] = Field(None)

    metadata = JSONFieldWithSchema(schema=PublicationMetadata)

    studies = models.ManyToManyField(
        Study, related_name="publications", through=StudyPublication
    )

    class Meta:
        verbose_name = "Publication"
        verbose_name_plural = "Publications"
        indexes = [
            GinIndex(
                name="idx_publication_title_trgm",
                fields=["title"],
                opclasses=["gin_trgm_ops"],
            ),
            # Fast fulltext (ish) search on the title.
        ]

    def __str__(self):
        return f"Publication {self.pk}: {Truncator(self.title).words(5)}"
