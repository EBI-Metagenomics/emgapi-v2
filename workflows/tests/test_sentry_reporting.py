import asyncio
import json
import logging
from unittest.mock import patch
from uuid import uuid4

import pytest
import sentry_sdk
from prefect import flow as prefect_flow
from prefect import get_run_logger, task
from sentry_sdk.transport import Transport

from workflows.prefect_utils.flows_utils import django_db_flow, django_db_task
from workflows.prefect_utils.sentry import ExpectedFlowFailure, before_send
from workflows.prefect_utils.slurm_flow import SubprocessFailedException


class MemoryTransport(Transport):
    def __init__(self):
        super().__init__()
        self.events = []

    def capture_envelope(self, envelope):
        for item in envelope.items:
            if event := item.get_event():
                self.events.append(event)


@pytest.fixture
def sentry_events():
    """Exercise the real SDK, including its default logging and dedupe integrations."""
    transport = MemoryTransport()
    client = sentry_sdk.Client(
        dsn="https://public@sentry.invalid/1",
        transport=transport,
        before_send=before_send,
        auto_enabling_integrations=False,
        environment="test",
        release="sentry-reporting-test",
    )
    with sentry_sdk.isolation_scope() as scope:
        scope.set_client(client)
        with patch("workflows.prefect_utils.flows_utils.close_stale_connections"):
            yield transport.events
    client.close()


def test_successful_flow_retry_is_quiet(sentry_events, prefect_harness):
    attempts = []

    @django_db_flow(retries=1, retry_delay_seconds=0)
    def recover():
        attempts.append(True)
        if len(attempts) == 1:
            raise RuntimeError("Transient flow failure")
        return "recovered"

    assert recover() == "recovered"
    assert len(attempts) == 2
    assert sentry_events == []


def test_successful_task_retry_is_quiet(sentry_events, prefect_harness):
    attempts = []

    @task(retries=1, retry_delay_seconds=0, persist_result=False)
    def flaky_task():
        attempts.append(True)
        if len(attempts) == 1:
            raise RuntimeError("Transient task failure")
        return "recovered"

    @django_db_flow
    def recover():
        return flaky_task()

    assert recover() == "recovered"
    assert len(attempts) == 2
    assert sentry_events == []


def test_exhausted_retries_report_once_with_safe_context(
    sentry_events, prefect_harness
):
    attempts = []
    sensitive_value = uuid4().hex

    @django_db_flow(name="sentry-test-terminal", retries=1, retry_delay_seconds=0)
    def fail(study_accession, assembly_analyses_batch_id, password):
        attempts.append(True)
        raise RuntimeError("Persistent pipeline failure")

    state = fail("PRJTEST1", "batch-42", sensitive_value, return_state=True)

    assert state.is_failed()
    assert len(attempts) == 2
    assert len(sentry_events) == 1
    event = sentry_events[0]
    context = event["contexts"]["prefect"]
    assert context["flow_name"] == "sentry-test-terminal"
    assert context["flow_run_id"] == str(state.state_details.flow_run_id)
    assert context["run_count"] == 2
    assert context["parameters"] == {
        "study_accession": "PRJTEST1",
        "assembly_analyses_batch_id": "batch-42",
    }
    assert event["tags"]["component"] == "prefect"
    assert event["tags"]["prefect.flow_name"] == "sentry-test-terminal"
    assert event["environment"] == "test"
    assert event["release"] == "sentry-reporting-test"
    assert sensitive_value not in json.dumps(event)
    assert all(
        "vars" not in frame
        for exception in event["exception"]["values"]
        for frame in exception.get("stacktrace", {}).get("frames", [])
    )


@pytest.mark.parametrize("wrap_exception", [False, True])
def test_child_and_parent_report_one_failure(
    sentry_events, prefect_harness, wrap_exception
):
    @django_db_flow(name="sentry-test-child")
    def child():
        raise ValueError("Child pipeline broke")

    @django_db_flow(name="sentry-test-parent")
    def parent():
        try:
            child()
        except ValueError as exc:
            if wrap_exception:
                raise RuntimeError("Parent could not finish") from exc
            raise

    assert parent(return_state=True).is_failed()
    assert len(sentry_events) == 1
    assert sentry_events[0]["contexts"]["prefect"]["flow_name"] == "sentry-test-child"


def test_handled_child_failure_is_still_reported(sentry_events, prefect_harness):
    @django_db_flow
    def child():
        raise RuntimeError("Handled pipeline failure")

    @django_db_flow
    def parent():
        try:
            child()
        except RuntimeError:
            get_run_logger().error("Pipeline failed; continuing other work")
        return "completed remaining work"

    assert parent() == "completed remaining work"
    assert len(sentry_events) == 1


def test_expected_failure_is_quiet(sentry_events, prefect_harness):
    @django_db_flow
    def qc_failure():
        raise ExpectedFlowFailure("Every sample failed QC")

    assert qc_failure(return_state=True).is_failed()
    assert sentry_events == []


@pytest.mark.parametrize(
    ("exit_code", "slurm_job_id"),
    [(1, None), (-9, "67890"), (None, "67890")],
)
def test_subprocess_task_failure_reports_once_with_process_context(
    sentry_events, prefect_harness, monkeypatch, exit_code, slurm_job_id
):
    if slurm_job_id is None:
        monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    else:
        monkeypatch.setenv("SLURM_JOB_ID", slurm_job_id)

    @django_db_task(persist_result=False)
    def failed_process():
        raise SubprocessFailedException(12345, exit_code, "Process failed")

    @django_db_flow(name="sentry-test-subprocess-pipeline")
    def pipeline():
        failed_process()

    state = pipeline(return_state=True)

    assert state.is_failed()
    assert isinstance(state.result(raise_on_failure=False), SubprocessFailedException)
    assert len(sentry_events) == 1
    event = sentry_events[0]
    assert event["contexts"]["subprocess"] == {
        "pid": 12345,
        "exit_code": exit_code,
    }
    if slurm_job_id is None:
        assert "slurm" not in event["contexts"]
    else:
        assert event["contexts"]["slurm"]["job_id"] == slurm_job_id
    assert event["fingerprint"] == [
        "{{ default }}",
        "sentry-test-subprocess-pipeline",
        str(exit_code),
    ]


@pytest.mark.asyncio
async def test_async_failure_has_no_duplicate_final_log(sentry_events, prefect_harness):
    @django_db_flow
    async def fail_async():
        raise RuntimeError("Async pipeline failure")

    state = await fail_async(return_state=True)
    assert state.is_failed()
    assert len(sentry_events) == 1


@pytest.mark.asyncio
async def test_concurrent_flows_keep_context_and_reports_separate(
    sentry_events, prefect_harness
):
    @django_db_flow(name="sentry-test-concurrent-child")
    async def child():
        await asyncio.sleep(0)
        raise RuntimeError("Concurrent child failure")

    @django_db_flow(name="sentry-test-concurrent-parent")
    async def parent(study_accession):
        await child()

    states = await asyncio.gather(
        parent("PRJCONCURRENT1", return_state=True),
        parent("PRJCONCURRENT2", return_state=True),
    )

    assert all(state.is_failed() for state in states)
    assert len(sentry_events) == 2
    contexts = {
        event["contexts"]["prefect"]["parameters"]["study_accession"]: event[
            "contexts"
        ]["prefect"]
        for event in sentry_events
    }
    for accession, state in zip(("PRJCONCURRENT1", "PRJCONCURRENT2"), states):
        assert contexts[accession]["root_flow_run_id"] == str(
            state.state_details.flow_run_id
        )
        assert (
            contexts[accession]["parent_flow_name"] == "sentry-test-concurrent-parent"
        )


def test_independent_runs_report_each_occurrence(sentry_events, prefect_harness):
    exception = RuntimeError("Reused exception in separate runs")

    @django_db_flow
    def fail():
        raise exception

    first = fail(return_state=True)
    second = fail(return_state=True)

    assert len(sentry_events) == 2
    assert {
        event["contexts"]["prefect"]["root_flow_run_id"] for event in sentry_events
    } == {
        str(first.state_details.flow_run_id),
        str(second.state_details.flow_run_id),
    }
    logging.getLogger("sentry-test.django").error("Unrelated error after flow exit")
    assert "prefect" not in sentry_events[-1].get("contexts", {})
    assert "component" not in sentry_events[-1].get("tags", {})


def test_existing_hooks_are_preserved(sentry_events, prefect_harness):
    calls = []

    def started(flow, run, state):
        calls.append("started")

    def failed(flow, run, state):
        calls.append("failed")

    running_hooks = [started]
    failure_hooks = [failed]

    @django_db_flow(on_running=running_hooks, on_failure=failure_hooks)
    def fail():
        raise RuntimeError("Hook preservation failure")

    assert fail(return_state=True).is_failed()
    assert calls == ["started", "failed"]
    assert running_hooks == [started]
    assert failure_hooks == [failed]
    assert len(sentry_events) == 1


def test_existing_hook_errors_are_reported_separately(sentry_events, prefect_harness):
    def failed_hook(flow, run, state):
        raise RuntimeError("Status update hook broke")

    @django_db_flow(on_failure=[failed_hook])
    def fail():
        raise ValueError("Original pipeline failure")

    state = fail(return_state=True)

    assert state.is_failed()
    assert isinstance(state.result(raise_on_failure=False), ValueError)
    assert len(sentry_events) == 2
    assert {event["exception"]["values"][-1]["type"] for event in sentry_events} == {
        "RuntimeError",
        "ValueError",
    }


def test_escaped_failure_is_not_reported_again(sentry_events, prefect_harness):
    @django_db_flow
    def fail():
        raise RuntimeError("Failure escaping to CLI")

    try:
        fail()
    except RuntimeError as exc:
        sentry_sdk.capture_exception(exc)
        # A caller may wrap the original error before its exception hook runs.
        try:
            raise ValueError("CLI wrapper failure") from exc
        except ValueError as wrapped:
            sentry_sdk.capture_exception(wrapped)

    assert len(sentry_events) == 1


def test_parameter_validation_preserves_existing_reports(
    sentry_events, prefect_harness
):
    def validated(value: int):
        return value

    raw = prefect_flow(name="raw validation")(validated)
    wrapped = django_db_flow(name="wrapped validation")(validated)
    assert raw("not-an-integer", return_state=True).is_failed()
    original_loggers = [event["logger"] for event in sentry_events]
    assert original_loggers
    sentry_events.clear()

    state = wrapped("not-an-integer", return_state=True)

    assert state.is_failed()
    assert [event["logger"] for event in sentry_events] == original_loggers
    assert all("prefect" not in event.get("contexts", {}) for event in sentry_events)


def test_unrelated_logging_still_reports(sentry_events):
    logging.getLogger("sentry-test.django").error("Unrelated application error")

    assert len(sentry_events) == 1
    assert sentry_events[0]["logentry"]["message"] == "Unrelated application error"


def test_unwrapped_prefect_flow_keeps_existing_logging_capture(
    sentry_events, prefect_harness
):
    @prefect_flow
    def raw_flow():
        raise RuntimeError("Unwrapped flow failure")

    assert raw_flow(return_state=True).is_failed()
    assert len(sentry_events) == 1
    assert sentry_events[0]["logger"] == "prefect.flow_runs"
    assert "prefect" not in sentry_events[0].get("contexts", {})


def test_reporting_error_does_not_replace_flow_failure(sentry_events, prefect_harness):
    @django_db_flow
    def fail():
        raise ValueError("Original failure")

    with patch("sentry_sdk.capture_exception", side_effect=RuntimeError("SDK failed")):
        state = fail(return_state=True)

    assert state.is_failed()
    assert isinstance(state.result(raise_on_failure=False), ValueError)
    assert sentry_events == []
