from workflows.models import AssemblyAnalysisPipeline

from .assembly import AssemblyResultSchema
from .base import PipelineResultSchema
from .map import MapResultSchema
from .virify import VirifyResultSchema

_RESULT_SCHEMAS = {
    AssemblyAnalysisPipeline.ASA: AssemblyResultSchema,
    AssemblyAnalysisPipeline.VIRIFY: VirifyResultSchema,
    AssemblyAnalysisPipeline.MAP: MapResultSchema,
}


def result_schema_for(pipeline: AssemblyAnalysisPipeline) -> PipelineResultSchema:
    """
    Make the result schema of an assembly analysis pipeline.

    :param pipeline: The pipeline.
    :return: A new schema instance (the schemas read ``EMG_CONFIG`` when they are made).
    :raises ValueError: If the pipeline has no result schema.
    """
    try:
        schema_class = _RESULT_SCHEMAS[pipeline]
    except KeyError:
        raise ValueError(f"Unsupported pipeline type: {pipeline}") from None
    return schema_class()
