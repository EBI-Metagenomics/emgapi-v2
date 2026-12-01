"""Ported from the MGnify RT Helper extension's tests (tests/unit.js). Fake requester data only."""

from datetime import datetime, timezone

from analysis_requests.rt_parsing import (
    RequestForm,
    TicketForm,
    Transaction,
    clean_name,
    combine_forms,
    detect_type,
    email_times,
    form_differences,
    is_study_accession,
    merged_ticket_ids,
    parse_request_form,
    parse_ticket,
    public_subject,
    request_forms,
    strip_quoted,
)

FORM = (
    "Study accession: PRJEB00001;Public;Analysis type: Assembly and analysis (generates and submits contig "
    "sequences, provides taxonomic and functional profile) of Metagenomic/metatranscriptomic raw-reads data.;"
    "Requester name: Ada Example;Email: ada@example.orgWebin: Webin-12345;"
    "Additional notes: Please process as four separate individuals.\nAply16: Illumina ERR1; PacBio ERR2."
)


def form(acc, analysis_type, notes):
    return (
        f"Study accession: {acc};Analysis type: {analysis_type};Requester name: A. Researcher;"
        f"Email: a@example.org;Webin: Webin-1;Additional notes: {notes}"
    )


def tx(ticket, type_, content="", created=None, creator="", id_=None):
    return Transaction(
        id=id_ or 0,
        ticket_id=ticket,
        type=type_,
        content=content,
        created=created,
        creator=creator,
    )


def test_form_fields_with_email_glued_to_webin():
    f = parse_request_form(FORM)
    assert f.accession == "PRJEB00001"
    assert f.privacy == "public"
    assert f.requester_name == "Ada Example"
    assert f.email == "ada@example.org"
    assert f.webin == "Webin-12345"
    assert f.notes.startswith("Please process")
    assert "Aply16" in f.notes  # multi-line notes kept
    assert f.type == "assembly"


def test_private_form_with_separated_fields():
    f = parse_request_form(
        "Study accession: ERP123456;Private;Analysis type: Analysis (provides taxonomic profile) of "
        "Amplicon/metabarcoding raw-reads data.;Requester name: B;Email: b@x.io;Webin: Webin-9;Additional notes: "
    )
    assert (f.privacy, f.accession, f.email, f.webin, f.notes) == (
        "private",
        "ERP123456",
        "b@x.io",
        "Webin-9",
        "",
    )


def test_type_detection_from_real_subjects():
    assert (
        detect_type(
            "Public Assembly and analysis (generates and submits contig sequences, provides taxonomic and "
            "functional profile) of Metagenomic/metatranscriptomic raw-reads data. request: PRJEB51534"
        )
        == "assembly"
    )
    assert (
        detect_type(
            "Public Analysis only (provides taxonomic profile) of Metagenomic/metatranscriptomic raw-reads data. "
            "request: PRJNA821874"
        )
        == "raw_reads"
    )
    assert (
        detect_type(
            "Private Analysis (provides taxonomic profile) of Amplicon/metabarcoding raw-reads data. "
            "request: PRJEB129389"
        )
        == "amplicon"
    )
    assert (
        detect_type(
            "Private  of Mixed (please provide details in the comments box) data. request: X"
        )
        == "unknown"
    )
    assert detect_type("Assembly+Analysis") == "assembly"


def test_subject_fallback_and_mismatch_warning():
    t = parse_ticket(
        1,
        "Private Analysis (provides taxonomic profile) of Amplicon/metabarcoding raw-reads data. request: PRJEB2",
        [tx(1, "Create", "nothing useful")],
    )
    assert (t.accession, t.type, t.privacy) == ("PRJEB2", "amplicon", "private")
    assert not t.has_form
    assert len(t.warnings) == 1

    t2 = parse_ticket(
        1,
        "Public Analysis only of Metagenomic raw-reads data. request: PRJEB9",
        [tx(1, "Create", FORM)],
    )
    assert t2.has_form
    assert any("PRJEB9" in w for w in t2.warnings)


def test_public_subject_only_rewrites_a_leading_private():
    assert (
        public_subject(
            "Private Analysis (provides taxonomic profile) of Amplicon data. request: PRJEB2"
        )
        == "Public Analysis (provides taxonomic profile) of Amplicon data. request: PRJEB2"
    )
    assert (
        public_subject("PRIVATE  of Mixed data. request: PRJNA1")
        == "Public  of Mixed data. request: PRJNA1"
    )
    assert public_subject("Public Analysis only. request: PRJEB9") is None
    assert public_subject("Re: Private data request") is None
    assert public_subject("") is None


def test_merged_ticket_ids():
    hist = [
        tx(862854, "Create"),
        tx(862858, "Create"),
        tx(873732, "Create"),
        tx(862854, "Correspond"),
    ]
    assert merged_ticket_ids(hist, 873732) == [862854, 862858]


def test_merged_tickets_with_several_forms():
    hist = [
        tx(1, "Create", form("PRJEB1", "Assembly+Analysis", "first")),
        tx(2, "Create", form("PRJEB1", "Analysis", "second")),
        tx(3, "Create", "Dear team, any news?"),
    ]
    forms = request_forms(hist)
    assert [f.ticket_id for f in forms] == [1, 2]  # plain emails are not forms
    combined = combine_forms(forms)
    assert (
        combined.type == "assembly"
    )  # a bare "Analysis" does not hide the earlier recognised type
    assert combined.notes.startswith("#2: second") and "#1: first" in combined.notes
    assert form_differences(forms) == []

    t = parse_ticket(3, "Re: Analysis request", hist)
    assert (t.accession, t.type, t.warnings) == ("PRJEB1", "assembly", [])

    other = request_forms([*hist, tx(4, "Create", form("PRJEB2", "Amplicon", ""))])
    assert form_differences(other) == ["accession", "type"]
    assert (
        "The merged tickets' forms disagree on accession."
        in parse_ticket(
            4, "", [*hist, tx(4, "Create", form("PRJEB2", "Amplicon", ""))]
        ).warnings
    )


def test_identical_notes_in_merged_forms_are_shown_once():
    def f(ticket, notes):
        return TicketForm(
            ticket, None, RequestForm(accession="PRJEB1", notes=notes, recognised=True)
        )

    assert combine_forms([f(1, "Same  note"), f(2, "same note ")]).notes == "same note"
    assert (
        combine_forms([f(1, "a"), f(2, "b"), f(3, "A")]).notes == "#3, #1: A\n\n#2: b"
    )
    assert combine_forms([f(1, "a"), f(2, "")]).notes == "#1: a"


def test_requester_name_loses_trailing_full_stops():
    f = parse_request_form(
        "Study accession: PRJEB1;Analysis type: Amplicon;Requester name: Jane Doe. ;Email: a@example.org;"
        "Webin: Webin-1;Additional notes: x"
    )
    assert f.requester_name == "Jane Doe"
    assert clean_name("J. R. Doe..") == "J. R. Doe"
    assert clean_name(".") is None
    assert clean_name("") is None


def test_mgnify_study_in_form_and_accession_anywhere_in_subject():
    f = parse_request_form(
        "Study accession: MGYS00002387;Analysis type: Analysis;Requester name: A;Email: a@example.org;"
        "Webin: Webin-1;Additional notes: x"
    )
    assert (f.accession, f.mgys) == (None, "MGYS00002387")
    t = parse_ticket(
        1, "Re: Analysis request - Study ERP108804 (MGYS00002387) [Ticket #862854]"
    )
    assert (t.accession, t.mgys) == ("ERP108804", "MGYS00002387")


def test_is_study_accession():
    assert is_study_accession(" PRJEB123 ")
    assert is_study_accession("SRP000001")
    assert not is_study_accession("MGYS00000001")


def test_strip_quoted():
    assert (
        strip_quoted("Thanks!\n\nOn Mon, 1 Dec 2026, MGnify wrote:\n> Dear …")
        == "Thanks!"
    )
    assert strip_quoted("ok thanks\n> earlier") == "ok thanks"
    assert strip_quoted("no quote here") == "no quote here"


def test_email_times():
    t = lambda h: datetime(2026, 11, 30, h, tzinfo=timezone.utc)  # noqa: E731
    hist = [
        tx(1, "Create", FORM, t(9), creator="webform"),
        tx(1, "Correspond", "Dear …", t(10), creator="curator"),
        tx(1, "Comment", "internal", t(11), creator="curator"),
        tx(1, "Correspond", "Any news?", t(12), creator="Ada@Example.org"),
    ]
    times = email_times(hist, ["ada@example.org"])
    assert times.last_requester_email_at == t(12)
    assert times.last_staff_reply_at == t(10)

    only_form = email_times(hist[:1], ["ada@example.org"])
    assert (only_form.last_requester_email_at, only_form.last_staff_reply_at) == (
        t(9),
        None,
    )


def test_message_kind():
    from analysis_requests.rt_parsing import message_kind

    people = ["Ada@example.org"]
    assert message_kind(tx(1, "Create", creator="webform"), people) == "request"
    assert (
        message_kind(tx(1, "Correspond", creator="ada@example.org"), people)
        == "from_requester"
    )
    assert (
        message_kind(tx(1, "Correspond", creator="curator"), people) == "to_requester"
    )
    assert message_kind(tx(1, "Comment", creator="curator"), people) == "comment"
    assert message_kind(tx(1, "Status", creator="curator"), people) is None


def test_html_to_text():
    from analysis_requests.rt_parsing import html_to_text

    markup = (
        "<style>p{color:red}</style><p>Dear A.&nbsp;Researcher,</p>"
        '<p>Started: <a href="https://prefect.example.org/runs/flow-run/1">assemble_study</a><br>Line two</p>'
        '<ul><li>one</li><li>two</li></ul><p>Mail <a href="mailto:x@example.org">x@example.org</a> · '
        '<a href="https://example.org">https://example.org</a></p>'
    )
    assert html_to_text(markup) == (
        "Dear A. Researcher,\n\n"
        "Started: assemble_study (https://prefect.example.org/runs/flow-run/1)\nLine two\n\n"
        "- one\n- two\n\n"
        "Mail x@example.org · https://example.org"
    )
    assert html_to_text("") == ""


def test_merged_tickets_keep_the_surviving_tickets_form():
    hist = [
        tx(1, "Create", form("PRJEB1", "Amplicon", "older ticket")),
        tx(3, "Create", form("PRJEB3", "Assembly+Analysis", "surviving ticket")),
        tx(
            2, "Create", form("PRJEB2", "Raw reads metagenomic", "newest merged ticket")
        ),
    ]
    t = parse_ticket(3, "Analysis request", hist)  # #1 and #2 were merged into #3
    assert (t.accession, t.type, t.notes) == ("PRJEB3", "assembly", "surviving ticket")
    # The forms disagree: still flagged.
    assert any("disagree" in w for w in t.warnings)
