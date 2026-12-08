from enum import Enum
from typing import Optional

from pydantic import BaseModel


class ImportOutcome(str, Enum):
    IMPORTED = "imported"
    NO_RESULTS = "no_results"
    VALIDATION_FAILED = "validation_failed"
    IMPORT_FAILED = "import_failed"


# The error type of each failed outcome, in the batch error log and the failure reason
_ERROR_TYPES = {
    ImportOutcome.VALIDATION_FAILED: "validation",
    ImportOutcome.IMPORT_FAILED: "import",
}


class ImportResult(BaseModel):
    """
    Result of validating and importing the results of one pipeline for one analysis.

    :param analysis_id: ID of the analysis
    :param outcome: What happened
    :param downloads_count: Number of downloads imported (only for IMPORTED)
    :param error: Error message (only for the failed outcomes)
    """

    analysis_id: int
    outcome: ImportOutcome
    downloads_count: Optional[int] = None
    error: Optional[str] = None

    @property
    def failed(self) -> bool:
        return self.outcome in _ERROR_TYPES

    @property
    def error_type(self) -> Optional[str]:
        """
        The error type of a failed outcome ("validation" or "import"), else None.
        """
        return _ERROR_TYPES.get(self.outcome)
