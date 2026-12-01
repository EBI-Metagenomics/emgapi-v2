"""
What a request needs next, ported from the MGnify RT Helper extension (`lib/status.js` `nextAction`).

Pure functions over plain values so they are easy to test and to reuse from the admin, the API and flows.
The models in `analysis_requests.models` call these with their own data.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Optional


class ActionKind(str, Enum):
    CHOOSE_TYPE = "choose-type"
    NOT_STARTED = "not-started"
    REPLY = "reply"
    BLOCKED = "blocked"
    RESUME = "resume"
    FAILED = "failed"
    RUNNING = "running"
    NEXT_STEP = "next-step"
    FINALIZE = "finalize"
    EMAIL_FINISHED = "email-finished"
    DONE = "done"


# Most urgent first. A request with several analysis types shows the most urgent of their next actions.
URGENCY: list[ActionKind] = [
    ActionKind.REPLY,
    ActionKind.FAILED,
    ActionKind.RESUME,
    ActionKind.CHOOSE_TYPE,
    ActionKind.NEXT_STEP,
    ActionKind.FINALIZE,
    ActionKind.EMAIL_FINISHED,
    ActionKind.BLOCKED,
    ActionKind.RUNNING,
    ActionKind.NOT_STARTED,
    ActionKind.DONE,
]


class ListGroup(str, Enum):
    """Groups of the requests list (the extension's Requests page)."""

    NEEDS_ACTION = "needs-action"
    WAITING = "waiting"
    RUNNING = "running"
    NOT_STARTED = "not-started"
    DONE = "done"


@dataclass(frozen=True)
class NextAction:
    kind: ActionKind
    label: str
    attention: bool
    step: Optional[str] = None

    @property
    def note_id(self) -> str:
        """Identifies this action for "Dismiss": a dismissed note comes back when the action changes."""
        return f"{self.kind.value}|{self.label}"

    @property
    def list_group(self) -> ListGroup:
        if self.attention:
            return ListGroup.NEEDS_ACTION
        return {
            ActionKind.BLOCKED: ListGroup.WAITING,
            ActionKind.RUNNING: ListGroup.RUNNING,
            ActionKind.NOT_STARTED: ListGroup.NOT_STARTED,
            ActionKind.DONE: ListGroup.DONE,
        }.get(self.kind, ListGroup.NEEDS_ACTION)


@dataclass(frozen=True)
class RunState:
    """The latest known Prefect state of the newest flow run of one step."""

    step: str
    state_type: str  # Prefect StateType, e.g. RUNNING, COMPLETED, FAILED, PAUSED
    state_name: str = ""


@dataclass(frozen=True)
class BatchSummary:
    """Progress of the assembly-analysis batches (ASA -> VIRify -> MAP) started by the assembly analysis flow."""

    total: int
    completed: int
    done: bool
    any_failed: bool


STEP_NAMES = {
    "amplicon": "Amplicon analysis",
    "raw_reads": "Raw-reads analysis",
    "assemble": "Assembly",
    "assembly_analysis": "Assembly analysis",
    "finalize": "Finalize",
}

FAILED_STATES = {"FAILED", "CRASHED"}


def step_name(step: str) -> str:
    return STEP_NAMES.get(step, step)


def analysis_next_action(
    steps: Sequence[str],
    latest_runs: dict[str, RunState],
    batch: Optional[BatchSummary] = None,
    finished_email_sent: bool = False,
) -> NextAction:
    """
    Next action for one analysis type of a request.

    :param steps: the type's steps in order, e.g. ["assemble", "assembly_analysis", "finalize"].
    :param latest_runs: newest flow run per step (steps without a run are left out).
    :param batch: assembly-analysis batch progress, once known.
    :param finished_email_sent: whether the "analysis finished" email was sent for this type.
    """
    if not steps:
        return NextAction(ActionKind.CHOOSE_TYPE, "Choose request type", True)
    if not latest_runs:
        return NextAction(ActionKind.NOT_STARTED, "Not started", False, steps[0])

    # The furthest step that has a run decides.
    for i in range(len(steps) - 1, -1, -1):
        step = steps[i]
        run = latest_runs.get(step)
        if run is None:
            continue
        name = step_name(step)
        state = (run.state_type or "UNKNOWN").upper()
        if state == "PAUSED":
            return NextAction(
                ActionKind.RESUME, f"{name}: waiting for resume", True, step
            )
        if state in FAILED_STATES:
            return NextAction(
                ActionKind.FAILED, f"{name}: {run.state_name or state}", True, step
            )
        if state == "CANCELLED":
            return NextAction(ActionKind.FAILED, f"{name}: cancelled", True, step)
        if state != "COMPLETED":
            return NextAction(
                ActionKind.RUNNING,
                f"{name}: {run.state_name or state.lower()}",
                False,
                step,
            )

        if step == "assembly_analysis":
            if batch is None:
                return NextAction(
                    ActionKind.RUNNING,
                    "Assembly analysis: batches running",
                    False,
                    step,
                )
            if not batch.done:
                return NextAction(
                    ActionKind.RUNNING,
                    f"Assembly analysis: {batch.completed}/{batch.total} batches done",
                    False,
                    step,
                )
            if batch.any_failed:
                return NextAction(
                    ActionKind.FAILED,
                    "Assembly analysis: some batches failed",
                    True,
                    step,
                )
            return NextAction(
                ActionKind.FINALIZE, "Batches done — run finalize", True, "finalize"
            )

        if i + 1 < len(steps):
            following = steps[i + 1]
            if step == "assemble":
                return NextAction(
                    ActionKind.NEXT_STEP,
                    "Assembled — start analysis of TPA study",
                    True,
                    following,
                )
            return NextAction(
                ActionKind.NEXT_STEP, f"Start {step_name(following)}", True, following
            )

        if not finished_email_sent:
            return NextAction(
                ActionKind.EMAIL_FINISHED, 'Done — send "finished" email', True, step
            )
        return NextAction(ActionKind.DONE, "Done", False, step)

    return NextAction(ActionKind.NOT_STARTED, "Not started", False, steps[0])


def request_next_action(
    analysis_actions: Sequence[tuple[str, NextAction]],
    has_new_requester_email: bool = False,
    blocked_on: Optional[str] = None,
    blocked_since: Optional[datetime] = None,
) -> NextAction:
    """
    Next action for a whole request.

    Order: a new email from the requester comes first, whatever the pipelines are doing (backlog item 5);
    then a blocked request shows what it waits for instead of "Not started" (item 4);
    otherwise the most urgent next action of its analysis types (item 3).

    :param analysis_actions: (type label, next action) per analysis type of the request.
    """
    if has_new_requester_email:
        return NextAction(ActionKind.REPLY, "New email from requester — reply", True)

    if blocked_on:
        who = {"ena": "ENA", "requester": "requester"}.get(blocked_on, blocked_on)
        since = f" since {blocked_since:%d %b %Y}" if blocked_since else ""
        return NextAction(ActionKind.BLOCKED, f"Waiting for {who}{since}", False)

    if not analysis_actions:
        return NextAction(ActionKind.CHOOSE_TYPE, "Choose request type", True)

    if len(analysis_actions) == 1:
        return analysis_actions[0][1]

    label, action = analysis_actions[0]
    for other_label, other in analysis_actions[1:]:
        if URGENCY.index(other.kind) < URGENCY.index(action.kind):
            label, action = other_label, other
    if action.step and action.label.startswith(step_name(action.step)):
        return action  # already says which analysis, e.g. "Raw-reads analysis: Failed"
    return NextAction(
        action.kind, f"{label} · {action.label}", action.attention, action.step
    )
