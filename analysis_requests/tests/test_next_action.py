from analysis_requests.next_action import (
    ActionKind,
    BatchSummary,
    ListGroup,
    NextAction,
    RunState,
    analysis_next_action,
    request_next_action,
)

ASSEMBLY = ["assemble", "assembly_analysis", "finalize"]


def runs(**states):
    return {step: RunState(step, state) for step, state in states.items()}


def test_no_type_asks_to_choose():
    a = analysis_next_action([], {})
    assert a.kind == ActionKind.CHOOSE_TYPE and a.attention


def test_no_runs_is_not_started_on_first_step():
    a = analysis_next_action(ASSEMBLY, {})
    assert (a.kind, a.step, a.attention) == (ActionKind.NOT_STARTED, "assemble", False)
    assert a.list_group == ListGroup.NOT_STARTED


def test_paused_failed_cancelled_running():
    assert (
        analysis_next_action(["amplicon"], runs(amplicon="PAUSED")).kind
        == ActionKind.RESUME
    )
    assert (
        analysis_next_action(["amplicon"], runs(amplicon="CRASHED")).kind
        == ActionKind.FAILED
    )
    assert (
        analysis_next_action(["amplicon"], runs(amplicon="CANCELLED")).label
        == "Amplicon analysis: cancelled"
    )
    running = analysis_next_action(["amplicon"], runs(amplicon="RUNNING"))
    assert (
        running.kind == ActionKind.RUNNING and running.list_group == ListGroup.RUNNING
    )


def test_assembled_asks_to_start_tpa_analysis():
    a = analysis_next_action(ASSEMBLY, runs(assemble="COMPLETED"))
    assert (a.kind, a.step) == (ActionKind.NEXT_STEP, "assembly_analysis")


def test_furthest_step_decides():
    a = analysis_next_action(
        ASSEMBLY, runs(assemble="FAILED", assembly_analysis="RUNNING")
    )
    assert a.kind == ActionKind.RUNNING and a.step == "assembly_analysis"


def test_assembly_analysis_batches():
    done = runs(assembly_analysis="COMPLETED")
    assert analysis_next_action(ASSEMBLY, done).kind == ActionKind.RUNNING
    partly = BatchSummary(total=4, completed=1, done=False, any_failed=False)
    assert (
        analysis_next_action(ASSEMBLY, done, partly).label
        == "Assembly analysis: 1/4 batches done"
    )
    failed = BatchSummary(total=4, completed=3, done=True, any_failed=True)
    assert analysis_next_action(ASSEMBLY, done, failed).kind == ActionKind.FAILED
    ok = BatchSummary(total=4, completed=4, done=True, any_failed=False)
    a = analysis_next_action(ASSEMBLY, done, ok)
    assert (a.kind, a.step) == (ActionKind.FINALIZE, "finalize")


def test_finished_email_then_done():
    finished = runs(amplicon="COMPLETED")
    assert (
        analysis_next_action(["amplicon"], finished).kind == ActionKind.EMAIL_FINISHED
    )
    a = analysis_next_action(["amplicon"], finished, finished_email_sent=True)
    assert a.kind == ActionKind.DONE and a.list_group == ListGroup.DONE


def test_new_email_beats_everything():
    running = NextAction(
        ActionKind.RUNNING, "Amplicon analysis: running", False, "amplicon"
    )
    a = request_next_action(
        [("Amplicon analysis", running)], has_new_requester_email=True
    )
    assert a.kind == ActionKind.REPLY and a.list_group == ListGroup.NEEDS_ACTION


def test_several_types_show_most_urgent():
    running = NextAction(
        ActionKind.RUNNING, "Amplicon analysis: running", False, "amplicon"
    )
    failed = NextAction(
        ActionKind.FAILED, "Raw-reads analysis: Failed", True, "raw_reads"
    )
    a = request_next_action(
        [("Amplicon analysis", running), ("Raw-reads analysis", failed)]
    )
    assert a.kind == ActionKind.FAILED
    assert a.label == "Raw-reads analysis: Failed"


def test_several_types_name_the_type_when_label_does_not():
    done = NextAction(
        ActionKind.EMAIL_FINISHED, 'Done — send "finished" email', True, "amplicon"
    )
    running = NextAction(
        ActionKind.RUNNING, "Raw-reads analysis: running", False, "raw_reads"
    )
    a = request_next_action(
        [("Raw-reads analysis", running), ("Amplicon analysis", done)]
    )
    assert a.label == 'Amplicon analysis · Done — send "finished" email'


def test_dismiss_key_changes_with_action():
    a = NextAction(ActionKind.RUNNING, "Assembly: running", False)
    b = NextAction(
        ActionKind.NEXT_STEP, "Assembled — start analysis of TPA study", True
    )
    assert a.note_id != b.note_id


def test_failed_ena_checks_before_anything_started_are_ena_issues():
    a = analysis_next_action(["amplicon"], {}, ena_checks_failed=True)
    assert (a.kind, a.label, a.attention) == (
        ActionKind.ENA_ISSUES,
        "ENA checks failed",
        False,
    )
    assert a.list_group == ListGroup.ENA_ISSUES
    # Once something runs, the ENA checks no longer decide.
    assert (
        analysis_next_action(
            ["amplicon"], runs(amplicon="RUNNING"), ena_checks_failed=True
        ).kind
        == ActionKind.RUNNING
    )
    # A new requester email still comes first.
    reply = request_next_action(
        [("Amplicon analysis", a)], has_new_requester_email=True
    )
    assert reply.kind == ActionKind.REPLY
