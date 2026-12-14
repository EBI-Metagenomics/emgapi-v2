"""Report terminal flow failures, keeping Prefect logs out of Sentry issues."""

import logging
import os
from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar
from threading import RLock
from typing import Any, Iterator
from uuid import UUID

import sentry_sdk
from prefect.client.schemas.objects import FlowRun
from prefect.context import FlowRunContext
from prefect.flows import Flow
from prefect.states import State
from prefect.utilities.urls import url_for
from sentry_sdk.integrations.dedupe import DedupeIntegration

logger = logging.getLogger(__name__)

_PARAMETERS = (
    "accession",
    "study_accession",
    "reads_study_accession",
    "assembly_analyses_batch_id",
    "batch_id",
)
_REPORT_MARKER = "_mgnify_sentry_reported_root"
_ACTIVE_FLOW: ContextVar[str | None] = ContextVar("sentry_active_flow", default=None)
# Keep IDs (not exceptions or results) after completion: async Prefect logs its
# final ERROR summary after leaving the flow context. Bound memory in workers.
_RUNS: OrderedDict[str, dict[str, Any]] = OrderedDict()
_LOCK = RLock()
_MAX_RUNS = 4096


class ExpectedFlowFailure(Exception):
    """An intentional failed outcome that should not create a Sentry issue."""


def _parameters(parameters: dict[str, Any]) -> dict[str, str]:
    return {
        parameter: str(value)[:200]
        for parameter in _PARAMETERS
        if isinstance(value := parameters.get(parameter), (str, int, UUID))
    }


def register_flow_run(flow: Flow, flow_run: FlowRun, state: State) -> None:
    """Register before execution, including attempts that will be retried."""
    run_id = str(flow_run.id)
    with _LOCK:
        parent = _RUNS.get(_ACTIVE_FLOW.get(), {})
        _RUNS[run_id] = {
            "root_flow_run_id": parent.get("root_flow_run_id", run_id),
            "parent_flow_name": parent.get("flow_name"),
            "flow_name": flow.name,
            "parameters": {
                **parent.get("parameters", {}),
                **_parameters(flow_run.parameters),
            },
        }
        _RUNS.move_to_end(run_id)
        while len(_RUNS) > _MAX_RUNS:
            _RUNS.popitem(last=False)


@contextmanager
def flow_reporting_context() -> Iterator[None]:
    """Carry parent identity through nested sync/async flow bodies."""
    context = FlowRunContext.get()
    token = _ACTIVE_FLOW.set(str(context.flow_run.id) if context else None)
    try:
        yield
    finally:
        _ACTIVE_FLOW.reset(token)


def _exception_chain(exception: BaseException | None) -> Iterator[Exception]:
    seen = set()
    while isinstance(exception, Exception) and id(exception) not in seen:
        seen.add(id(exception))
        yield exception
        # An explicit cause represents propagation. An implicit __context__ may
        # instead be a new bug in error handling, which deserves its own report.
        exception = exception.__cause__


def _is_expected(error: Exception) -> bool:
    return isinstance(error, ExpectedFlowFailure)


def before_send(event: dict[str, Any], hint: dict[str, Any]) -> dict[str, Any] | None:
    """Suppress automatic run-log events, retaining their SDK breadcrumbs.

    Sentry 2.25 resets its built-in dedupe state when before_send drops an
    exception event, so the terminal hook can still capture that exception.
    Unwrapped flows and ordinary Django logging keep their existing behavior.
    """
    exc_info = hint.get("exc_info")
    if exc_info:
        chain = list(_exception_chain(exc_info[1]))
        if any(_is_expected(error) for error in chain):
            return None
        if event.get("tags", {}).get("component") != "prefect" and any(
            getattr(error, _REPORT_MARKER, None) for error in chain
        ):
            # The same error can escape the engine to a CLI exception hook.
            return None
    record = hint.get("log_record")
    if record is not None and record.name in (
        "prefect.flow_runs",
        "prefect.task_runs",
    ):
        # These are separate engine/hook failures, not the failed-flow event
        # replaced by our hook. Preserve Prefect 3.4's existing crash reporting.
        if record.getMessage().startswith(
            ("Crash detected!", "An error was encountered while running hook")
        ):
            return event
        run_id = getattr(record, "flow_run_id", None)
        context = FlowRunContext.get()
        with _LOCK:
            managed = str(run_id) in _RUNS or (
                context is not None
                and str(run_id) == str(context.flow_run.id)
                and report_flow_failure in context.flow.on_failure_hooks
            )
        if managed:
            return None

    if event.get("tags", {}).get("component") == "prefect":
        # SDK defaults include frame locals; those may contain commands,
        # credentials or entire model objects, beyond our context allowlist.
        for exception in event.get("exception", {}).get("values", []):
            for frame in exception.get("stacktrace", {}).get("frames", []):
                frame.pop("vars", None)
    return event


def report_flow_failure(flow: Flow, flow_run: FlowRun, state: State) -> None:
    """Capture one actionable exception per propagation chain and root run.

    Prefect invokes this only after the flow's retries are exhausted. A child
    failure is still reported if its parent handles it and completes normally.
    Reporting errors must never change the original workflow outcome.
    """
    if not state.is_failed() or not sentry_sdk.is_initialized():
        return
    try:
        if flow_run.run_count == 0:
            # Parameter validation failed before on_running. Its existing log
            # capture has already happened; only suppress the final summary.
            register_flow_run(flow, flow_run, state)
            return
        exception = state.result(raise_on_failure=False, _sync=True)
        if not isinstance(exception, Exception):
            return
        chain = list(_exception_chain(exception))
        if any(_is_expected(error) for error in chain):
            return

        run_id = str(flow_run.id)
        with _LOCK:
            registered = _RUNS.get(run_id, {})
            root_id = registered.get("root_flow_run_id", run_id)
            if any(getattr(error, _REPORT_MARKER, None) == root_id for error in chain):
                return

            with sentry_sdk.new_scope() as scope:
                scope.set_tag("component", "prefect")
                scope.set_tag("prefect.flow_name", flow.name)
                scope.set_context(
                    "prefect",
                    {
                        "flow_name": flow.name,
                        "flow_run_id": run_id,
                        "flow_run_name": flow_run.name,
                        "root_flow_run_id": root_id,
                        "parent_flow_name": registered.get("parent_flow_name"),
                        "deployment_id": (
                            str(flow_run.deployment_id)
                            if flow_run.deployment_id
                            else None
                        ),
                        "run_count": flow_run.run_count,
                        "state": state.name,
                        "url": url_for(flow_run),
                        "parameters": registered.get(
                            "parameters", _parameters(flow_run.parameters)
                        ),
                    },
                )
                subprocess_error = next(
                    (
                        error
                        for error in chain
                        if hasattr(error, "pid") and hasattr(error, "exitcode")
                    ),
                    None,
                )
                if subprocess_error is not None:
                    scope.set_context(
                        "subprocess",
                        {
                            "pid": subprocess_error.pid,
                            "exit_code": subprocess_error.exitcode,
                        },
                    )
                    # Process failures share a Python raise site. Separate them
                    # by pipeline and exit code, never by unique process/run IDs.
                    scope.fingerprint = [
                        "{{ default }}",
                        flow.name,
                        str(subprocess_error.exitcode),
                    ]
                if job_id := os.getenv("SLURM_JOB_ID"):
                    scope.set_context("slurm", {"job_id": job_id})
                # Our root-scoped check above owns deduplication. The SDK's
                # last-exception identity check otherwise drops an exception
                # object reused in a later, independent root run.
                DedupeIntegration.reset_last_seen()
                event_id = sentry_sdk.capture_exception(exception)
            if event_id:
                for error in chain:
                    setattr(error, _REPORT_MARKER, root_id)
    except Exception:
        logger.warning("Could not report Prefect failure to Sentry", exc_info=True)
