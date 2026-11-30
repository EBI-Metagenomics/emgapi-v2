"""The state of the proteins app, and the checks of it that fail."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

from django.db import connections
from django.db.models import Count, Min

from analyses.models import Analysis
from proteins.dataset import parquet_files
from proteins.dataset.export import metadata_snapshot
from proteins.ingestion.assembly_analyses import (
    annotated_assembly_analyses,
    versions_with_rules,
)
from proteins.models import (
    AssemblyProteins,
    DatasetUpdate,
    StagedContig,
    StagedOccurrence,
    StagedProtein,
)
from proteins.routers import MGYP

UPDATE_OVERDUE = timedelta(hours=36)
STAGED_OVERDUE = timedelta(hours=48)
# The check runs daily, so its report lists the dataset updates since the previous report.
REPORTED_UPDATES = timedelta(days=1)
# An MGYP has 12 digits.
MAX_PROTEIN_ID = 10**12 - 1
HEADROOM_WARNING = 0.9
STAGED_MODELS = (StagedProtein, StagedContig, StagedOccurrence)
# The versions of MGnify v1. The migration of the current protein database gives 4.1 and 5.0 their
# records, and the current protein database holds none of the older ones.
LEGACY_VERSIONS = (
    Analysis.PipelineVersions.v1,
    Analysis.PipelineVersions.v2,
    Analysis.PipelineVersions.v3,
    Analysis.PipelineVersions.v4,
    Analysis.PipelineVersions.v4_1,
    Analysis.PipelineVersions.v5,
)


class Status(NamedTuple):
    last_update: datetime | None  # when the latest done dataset update finished
    last_day: date | None
    updates: list[
        tuple[date, str, datetime, str | None]
    ]  # dataset updates started in the last day, oldest first
    staged: dict[str, int]
    oldest_staged: datetime | None
    last_protein_id: int
    no_rule: dict[
        str, int
    ]  # annotated assembly analyses by pipeline version, of versions without gene-caller rules
    withheld: list[
        str
    ]  # MGYAs of assembly proteins records in neither emgapi-v2 nor v1
    from_v1: int | None  # MGYAs whose metadata is from MGnify v1, None without its copy

    def report(self) -> str:
        return "\n".join(
            [
                f"Last dataset update: day {self.last_day}, finished at {self.last_update}",
                "Dataset updates started in the last day:"
                + ("" if self.updates else " none"),
                *(
                    f"  day {day}, started at {started_at}: {outcome}"
                    + (f", {message}" if message else "")
                    for day, outcome, started_at, message in self.updates
                ),
                "Staged rows: "
                + ", ".join(f"{table} {rows}" for table, rows in self.staged.items())
                + (
                    f", the oldest at {self.oldest_staged}"
                    if self.oldest_staged
                    else ""
                ),
                f"Last protein id: {self.last_protein_id}, {self.last_protein_id / MAX_PROTEIN_ID:.4%} of the MGYP range",
                "Annotated assembly analyses of pipeline versions with no gene-caller rule: "
                + (", ".join(f"{v} {n}" for v, n in self.no_rule.items()) or "none"),
                f"MGYAs of assembly proteins records in neither emgapi-v2 nor MGnify v1: {len(self.withheld)}"
                + (
                    f", for example {', '.join(self.withheld[:10])}"
                    if self.withheld
                    else ""
                ),
                "MGYAs whose metadata is from MGnify v1: "
                + (
                    f"none, as the protein dataset has no {parquet_files.V1_ANALYSES}"
                    if self.from_v1 is None
                    else str(self.from_v1)
                ),
            ]
        )

    def problems(self, now: datetime | None = None) -> list[str]:
        """The checks that fail.

        :param now: The time to check against, by default now.
        """
        now = now or datetime.now(timezone.utc)
        found = []
        if self.last_update is None or now - self.last_update > UPDATE_OVERDUE:
            found.append(f"the last dataset update finished at {self.last_update}")
        if self.oldest_staged and now - self.oldest_staged > STAGED_OVERDUE:
            found.append(f"rows have been staged since {self.oldest_staged}")
        if self.last_protein_id > HEADROOM_WARNING * MAX_PROTEIN_ID:
            found.append(
                f"protein ids are at {self.last_protein_id}, above {HEADROOM_WARNING:.0%} of {MAX_PROTEIN_ID}"
            )
        if self.no_rule:
            found.append(
                "annotated assembly analyses of pipeline versions with no gene-caller rule, which the listing skips: "
                + ", ".join(f"{v} {n}" for v, n in self.no_rule.items())
            )
        if self.withheld:
            found.append(
                f"{len(self.withheld)} MGYAs of assembly proteins records are in neither emgapi-v2"
                " nor MGnify v1, so releases publish none of their proteins"
            )
        if self.from_v1 == 0:
            found.append(
                f"no MGYA's metadata is from MGnify v1 any more, so {parquet_files.V1_ANALYSES} in the"
                " protein dataset can be deleted"
            )
        return found


def status(root: Path, now: datetime | None = None) -> Status:
    """The state of the MGYP database, and of MGnify v1's copy in the protein dataset.

    :param root: The protein dataset's directory.
    :param now: The time to report up to, by default now.
    """
    now = now or datetime.now(timezone.utc)
    last = (
        DatasetUpdate.objects.filter(status=DatasetUpdate.Status.DONE)
        .order_by("-day", "-id")
        .first()
    )
    updates = list(
        DatasetUpdate.objects.filter(started_at__gt=now - REPORTED_UPDATES)
        .order_by("started_at", "id")
        .values_list("day", "status", "started_at", "message")
    )

    staged, oldest = {}, []
    for model in STAGED_MODELS:
        counts = model.objects.aggregate(rows=Count("id"), first=Min("staged_at"))
        staged[model._meta.db_table] = counts["rows"]
        oldest += [counts["first"]] if counts["first"] else []

    # Raw SQL: the ORM cannot read a sequence.
    with connections[MGYP].cursor() as cursor:
        cursor.execute("SELECT last_value FROM protein_id_seq")
        (last_protein_id,) = cursor.fetchone()

    no_rule = dict(
        annotated_assembly_analyses()
        .exclude(pipeline_version__in=[*versions_with_rules(), *LEGACY_VERSIONS])
        .values_list("pipeline_version")
        .annotate(Count("id"))
        .order_by("pipeline_version")
    )

    mgyas = list(
        AssemblyProteins.objects.order_by("analysis_accession").values_list(
            "analysis_accession", flat=True
        )
    )
    known = metadata_snapshot.find_analyses(mgyas, root)

    return Status(
        last.finished_at if last else None,
        last.day if last else None,
        updates,
        staged,
        min(oldest, default=None),
        last_protein_id,
        no_rule,
        [mgya for mgya in mgyas if mgya not in known],
        (
            sum(analysis["from_v1"] for analysis in known.values())
            if (root / parquet_files.V1_ANALYSES).exists()
            else None
        ),
    )
