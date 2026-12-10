from typing import Literal, Optional

from django.db.models import Q
from ninja import Query, Schema
from ninja_extra import api_controller, http_get, paginate
from ninja_extra.schemas import NinjaPaginationResponseSchema
from pydantic import Field

import analyses.models
from analyses.schemas import (
    MGnifyAnalysis,
    MGnifyPublication,
    MGnifySampleWithMetadata,
    MGnifyStudy,
    MGnifyStudyDetail,
    OrderByFilter,
)
from emgapiv2.api import perms
from emgapiv2.api.auth import DjangoSuperUserAuth, NoAuth, WebinJWTAuth
from emgapiv2.api.perms import UnauthorisedIsUnfoundController
from emgapiv2.api.schema_utils import (
    ApiSections,
    BiomeFilter,
    make_links_section,
    make_related_detail_link,
)


class MGnifyStudyAccessionLookup(Schema):
    accession: str = Field(
        ...,
        description="The MGnify study accession corresponding to the requested INSDC study/project accession.",
        examples=["MGYS00000001"],
    )


class StudyListFilters(BiomeFilter):
    """Use whole-column containment to reuse the study features GIN index."""

    has_analyses_from_pipeline: Optional[analyses.models.Analysis.PipelineVersions] = (
        Field(
            None,
            description="Only studies with ready analyses from this exact pipeline version. "
            "Experiment type and pipeline version filters match independently.",
        )
    )

    experiment_type: Optional[analyses.models.Analysis.ExperimentTypes] = Field(
        None,
        description="Only studies with ready analyses of this experiment type.",
    )

    search: Optional[str] = Field(
        None,
        description="Search within study titles and accessions",
        q=["title__icontains", "accession", "ena_accessions__icontains"],
    )

    def filter_has_analyses_from_pipeline(self, version: str | None) -> Q:
        if not version:
            return Q()
        return Q(features__contains={"pipeline_versions": [version]})

    def filter_experiment_type(self, experiment_type: str | None) -> Q:
        if not experiment_type:
            return Q()
        return Q(features__contains={"experiment_types": [experiment_type]})


@api_controller("studies", tags=[ApiSections.STUDIES])
class StudyController(UnauthorisedIsUnfoundController):
    @http_get(
        "/insdc/{accession}",
        response=MGnifyStudyAccessionLookup,
        summary="Find a MGnify study by its corresponding INSDC study/project accession",
        description="Returns the MGnify study accession corresponding to an INSDC study/project accession.",
        operation_id="get_mgnify_study_accession_by_insdc_accession",
        openapi_extra=make_links_section(
            make_related_detail_link(
                related_detail_operation_id="get_mgnify_study",
                self_object_name="studyAccession",
                related_object_name="study",
                related_id_in_response="accession",
                from_list_to_detail=False,
            )
        ),
    )
    def get_mgnify_study_accession_by_insdc_accession(self, accession: str):
        mgnify_study = self.get_object_or_exception(
            analyses.models.Study.public_objects.select_related(None).only("accession"),
            ena_accessions__contains=[accession],
        )
        return {"accession": mgnify_study.accession}

    @http_get(
        "/{accession}",
        response=MGnifyStudyDetail,
        summary="Get the detail of a single study analysed by MGnify",
        description="MGnify studies inherit directly from studies (or projects) in ENA.",
        operation_id="get_mgnify_study",
        auth=[WebinJWTAuth(), DjangoSuperUserAuth(), NoAuth()],
        permissions=[
            perms.IsPublic | perms.IsWebinOwner | perms.IsAdminUserWithObjectPerms
        ],
    )
    def get_mgnify_study(self, accession: str):
        return self.get_object_or_exception(
            analyses.models.Study.objects_not_suppressed, accession=accession
        )

    @http_get(
        "/",
        response=NinjaPaginationResponseSchema[MGnifyStudy],
        summary="List all studies analysed by MGnify",
        description="MGnify studies inherit directly from studies (or projects) in ENA.",
        operation_id="list_mgnify_studies",
    )
    @paginate()
    def list_mgnify_studies(
        self,
        order: OrderByFilter[
            Literal["accession", "-accession", "updated_at", "-updated_at", ""]
        ] = Query(...),
        filters: StudyListFilters = Query(...),
    ):
        qs = analyses.models.Study.public_objects.all()
        qs = order.order_by(qs)
        qs = filters.filter(qs)
        return qs

    @http_get(
        "/{accession}/analyses/",
        response=NinjaPaginationResponseSchema[MGnifyAnalysis],
        summary="List MGnify Analyses associated with this Study",
        description="MGnify analyses correspond to an individual Run or Assembly within this study,"
        "analysed by a MGnify Pipeline. ",
        operation_id="list_mgnify_study_analyses",
        tags=[ApiSections.STUDIES, ApiSections.ANALYSES],
        openapi_extra=make_links_section(
            make_related_detail_link(
                related_detail_operation_id="get_mgnify_analysis",
                self_object_name="study",
                related_object_name="analysis",
                related_id_in_response="accession",
                from_list_to_detail=True,
            )
        ),
        auth=[WebinJWTAuth(), DjangoSuperUserAuth(), NoAuth()],
        permissions=[
            perms.IsPublic | perms.IsWebinOwner | perms.IsAdminUserWithObjectPerms
        ],
    )
    @paginate()
    def list_mgnify_study_analyses(
        self,
        accession: str,
        order: OrderByFilter[
            Literal[
                "accession", "-accession", "sample_accession", "-sample_accession", ""
            ]
        ] = Query(...),
    ):
        study = self.get_object_or_exception(
            analyses.models.Study.objects_not_suppressed, accession=accession
        )
        qs = analyses.models.Analysis.objects_not_suppressed.filter(
            study=study, is_ready=True
        )
        if order.order in {"sample_accession", "-sample_accession"}:
            qs = qs.alias(
                sample_accession=analyses.models.Sample.build_first_accession_expression(
                    "sample__ena_accessions"
                )
            )
            accession_order = (
                "-accession" if order.order.startswith("-") else "accession"
            )
            return qs.order_by(order.order, accession_order)
        return order.order_by(qs)

    @http_get(
        "/{accession}/publications/",
        response=NinjaPaginationResponseSchema[MGnifyPublication],
        summary="List Publications associated with this Study",
        description="List all publications associated with this study.",
        operation_id="list_mgnify_study_publications",
        tags=[ApiSections.STUDIES, ApiSections.PUBLICATIONS],
        openapi_extra=make_links_section(
            make_related_detail_link(
                related_detail_operation_id="get_mgnify_publication",
                self_object_name="study",
                related_object_name="publication",
                related_id_in_response="pubmed_id",
                from_list_to_detail=True,
                related_lookup_param="pubmed_id",
            )
        ),
        auth=[WebinJWTAuth(), DjangoSuperUserAuth(), NoAuth()],
        permissions=[
            perms.IsPublic | perms.IsWebinOwner | perms.IsAdminUserWithObjectPerms
        ],
    )
    @paginate()
    def list_mgnify_study_publications(self, accession: str):
        return self.get_object_or_exception(
            analyses.models.Study.objects_not_suppressed, accession=accession
        ).publications.all()

    @http_get(
        "/{accession}/samples/",
        response=NinjaPaginationResponseSchema[MGnifySampleWithMetadata],
        summary="List Samples associated with this Study",
        description="List all samples associated with this study.",
        operation_id="list_mgnify_study_samples",
        tags=[ApiSections.STUDIES, ApiSections.SAMPLES],
        openapi_extra=make_links_section(
            make_related_detail_link(
                related_detail_operation_id="get_mgnify_sample",
                self_object_name="study",
                related_object_name="sample",
                related_id_in_response="accession",
                from_list_to_detail=True,
                related_lookup_param="accession",
            )
        ),
        auth=[WebinJWTAuth(), DjangoSuperUserAuth(), NoAuth()],
        permissions=[
            perms.IsPublic | perms.IsWebinOwner | perms.IsAdminUserWithObjectPerms
        ],
    )
    @paginate()
    def list_mgnify_study_samples(self, accession: str):
        study = self.get_object_or_exception(
            analyses.models.Study.objects_not_suppressed, accession=accession
        )
        return analyses.models.Sample.objects_not_suppressed.filter(studies=study)
