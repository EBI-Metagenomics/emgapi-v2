"""RT sync against a fake RT. Fake requester data only; nothing here talks to a real RT."""

import base64
from datetime import datetime, timedelta, timezone

import pytest

from analyses.models import Study
from analysis_requests.models import AnalysisRequest
from analysis_requests.next_action import ActionKind
from analysis_requests.rt_parsing import Transaction
from analysis_requests.rt_sync import RestRTSource, RTTicket, sync_queue, sync_ticket
from ena.models import Study as ENAStudy

T0 = datetime(2026, 11, 30, 9, tzinfo=timezone.utc)


def form(
    acc="PRJEB70011",
    analysis_type="Amplicon/metabarcoding raw-reads data",
    notes="Samples 1–4 are controls.",
):
    return (
        f"Study accession: {acc};Private;Analysis type: Analysis of {analysis_type};Requester name: A. Researcher.;"
        f"Email: a.researcher@example.orgWebin: Webin-00000;Additional notes: {notes}"
    )


class FakeRT:
    def __init__(self):
        self.tickets: dict[int, RTTicket] = {}
        self.histories: dict[int, list[Transaction]] = {}
        self.merged_into: dict[int, int] = {}
        self.broken: set[int] = set()

    def add(
        self,
        ticket_id,
        subject,
        history,
        status="open",
        requestors=("a.researcher@example.org",),
    ):
        self.tickets[ticket_id] = RTTicket(
            ticket_id, subject, status, "curator", list(requestors)
        )
        self.histories[ticket_id] = history

    def open_tickets(self):
        return [
            (i, t.last_updated)
            for i, t in self.tickets.items()
            if t.status in ("new", "open", "stalled")
        ]

    def ticket(self, ticket_id):
        if ticket_id in self.broken:
            raise ConnectionError("RT unavailable")
        return self.tickets[self.merged_into.get(ticket_id, ticket_id)]

    def history(self, ticket_id):
        return self.histories[ticket_id]


def create(ticket, content, at=T0):
    return Transaction(
        id=ticket * 10,
        ticket_id=ticket,
        type="Create",
        created=at,
        creator="webform",
        content=content,
    )


def correspond(ticket, creator, at, content="…"):
    return Transaction(
        id=int(at.timestamp()),
        ticket_id=ticket,
        type="Correspond",
        created=at,
        creator=creator,
        content=content,
    )


@pytest.mark.django_db
def test_new_ticket_creates_a_request():
    ena_study = ENAStudy.objects.create(accession="PRJEB70011", title="Fake study")
    rt = FakeRT()
    rt.add(
        900201,
        "Private Analysis of Amplicon data. request: PRJEB70011",
        [create(900201, form())],
    )

    request, outcome = sync_ticket(rt, 900201)

    assert outcome == "created"
    request.refresh_from_db()
    assert request.study_accession == "PRJEB70011"
    assert request.is_private
    assert request.requester_name == "A. Researcher"
    assert request.requester_email == "a.researcher@example.org"
    assert request.webin_submitter == "Webin-00000"
    assert request.requester_notes == "Samples 1–4 are controls."
    assert request.ena_study == ena_study
    assert (request.rt_status, request.rt_owner, request.rt_parse_warnings) == (
        "open",
        "curator",
        [],
    )
    assert [a.analysis_type for a in request.requested_analyses.all()] == ["amplicon"]
    # A new ticket needs its confirmation reply.
    assert request.next_action().kind == ActionKind.REPLY


@pytest.mark.django_db
def test_resync_keeps_curator_edits_and_refreshes_rt_state():
    rt = FakeRT()
    rt.add(
        900201,
        "Private Analysis of Amplicon data. request: PRJEB70011",
        [create(900201, form())],
    )
    request, _ = sync_ticket(rt, 900201)
    request.study_accession = "PRJEB70012"  # corrected by a curator
    request.is_private = False
    request.save()

    rt.tickets[900201].status = "stalled"
    rt.histories[900201].append(correspond(900201, "curator", T0 + timedelta(hours=1)))
    request, outcome = sync_ticket(rt, 900201)

    assert outcome == "updated"
    assert (request.study_accession, request.is_private, request.rt_status) == (
        "PRJEB70012",
        False,
        "stalled",
    )
    assert request.last_staff_reply_at == T0 + timedelta(hours=1)
    assert request.next_action().kind == ActionKind.NOT_STARTED
    assert request.requested_analyses.count() == 1


@pytest.mark.django_db
def test_new_requester_email_needs_reply_and_ends_wait_for_requester():
    rt = FakeRT()
    rt.add(
        900201,
        "Analysis request",
        [
            create(900201, form()),
            correspond(900201, "curator", T0 + timedelta(hours=1)),
        ],
    )
    request, _ = sync_ticket(rt, 900201)
    request.mark_blocked(AnalysisRequest.BlockedOn.REQUESTER)
    assert not request.has_new_requester_email

    rt.histories[900201].append(
        correspond(900201, "A.Researcher@example.org", T0 + timedelta(days=1))
    )
    request, _ = sync_ticket(rt, 900201)

    assert request.blocked_on is None
    assert request.has_new_requester_email
    assert request.next_action().kind == ActionKind.REPLY


@pytest.mark.django_db
def test_merged_ticket_keeps_its_request_under_the_surviving_number():
    rt = FakeRT()
    rt.add(
        862854,
        "Analysis request: PRJEB1",
        [create(862854, form("PRJEB1", "Assembly+Analysis", "first"))],
    )
    old, _ = sync_ticket(rt, 862854)

    # In RT, 862854 is merged into 873732, which brings its own form.
    rt.add(
        873732,
        "Analysis request: PRJEB1",
        [
            create(862854, form("PRJEB1", "Assembly+Analysis", "first")),
            create(
                873732, form("PRJEB1", "Analysis", "second"), T0 + timedelta(days=1)
            ),
        ],
    )
    rt.merged_into[862854] = 873732
    request, outcome = sync_ticket(rt, 862854)

    assert outcome == "updated"
    assert request.pk == old.pk
    assert (request.rt_ticket_id, request.rt_merged_ticket_ids) == (873732, [862854])
    assert AnalysisRequest.objects.count() == 1


@pytest.mark.django_db
def test_links_mgnify_study_given_on_the_form():
    ena_study = ENAStudy.objects.create(accession="PRJEB2", title="Fake")
    study = Study.objects.create(ena_study=ena_study, title="Fake")
    rt = FakeRT()
    rt.add(1, "Analysis request", [create(1, form(study.accession))])
    request, _ = sync_ticket(rt, 1)
    assert request.study == study
    assert request.study_accession == ""


@pytest.mark.django_db
def test_queue_sync_skips_non_requests_and_survives_failures():
    rt = FakeRT()
    rt.add(1, "Analysis request: PRJEB1", [create(1, form("PRJEB1"))])
    rt.add(
        2, "Question about my data", [create(2, "Hello, how do I download my results?")]
    )
    rt.add(3, "Analysis request: PRJEB3", [create(3, form("PRJEB3"))])
    rt.add(
        4, "Analysis request: PRJEB4", [create(4, form("PRJEB4"))], status="resolved"
    )
    rt.broken.add(3)

    result = sync_queue(rt)

    assert (result.created, result.skipped, result.failed) == ([1], [2], [3])
    assert list(AnalysisRequest.objects.values_list("rt_ticket_id", flat=True)) == [1]


# --- RestRTSource with a fake HTTP session (shapes as in RT's REST 2.0 docs) ---


class FakeResponse:
    def __init__(self, data):
        self.data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class FakeSession:
    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def request(self, method, url, params, json=None):
        self.calls.append((method, url, params, json))
        path = url.rsplit("/2.0/", 1)[1]
        # Pages not given in a test are empty (e.g. no bulk answer: the per-message fallback is used).
        return FakeResponse(
            self.pages.get((path, params["page"]), {"pages": 1, "items": []})
        )


class FakeClient:
    url = "https://rt.example.org/REST/2.0/"

    def __init__(self, pages):
        self.session = FakeSession(pages)

    def get_ticket(self, ticket_id):
        return {
            "id": 873732,
            "Subject": "Analysis request",
            "Status": "open",
            "Owner": {"type": "user", "id": "curator"},
            "Requestor": [{"type": "user", "id": "a.researcher@example.org"}],
        }

    def search(self, queue, raw_query, query_format):
        assert queue == "emg_queue" and "Status='open'" in raw_query
        assert query_format == ["LastUpdated"]
        return iter(
            [{"id": "873732", "LastUpdated": "2026-11-30T09:00:00Z"}, {"id": "873733"}]
        )


def b64(text):
    return base64.b64encode(text.encode()).decode()


def test_rest_source_reads_tickets_history_and_message_text():
    pages = {
        ("ticket/873732/history", 1): {
            "pages": 2,
            "items": [
                {
                    "id": "11",
                    "Type": "Create",
                    "Created": "2026-11-30T09:00:00Z",
                    "ObjectId": "862854",
                    "Creator": {"type": "user", "id": "webform"},
                },
            ],
        },
        ("ticket/873732/history", 2): {
            "pages": 2,
            "items": [
                {
                    "id": "12",
                    "Type": "Status",
                    "Created": "2026-11-30T10:00:00Z",
                    "ObjectId": "873732",
                    "Creator": {"type": "user", "id": "curator"},
                },
            ],
        },
        ("transaction/11/attachments", 1): {
            "pages": 1,
            "items": [
                {"ContentType": "multipart/mixed", "Content": ""},
                {"ContentType": "text/plain; charset=utf-8", "Content": b64(form())},
            ],
        },
    }
    source = RestRTSource(client=FakeClient(pages), queue="emg_queue")

    assert source.open_tickets() == [(873732, T0), (873733, None)]
    ticket = source.ticket(862854)
    assert (ticket.id, ticket.owner, ticket.requestors) == (
        873732,
        "curator",
        ["a.researcher@example.org"],
    )

    history = source.history(873732)
    assert [(t.id, t.ticket_id, t.type, t.creator) for t in history] == [
        (11, 862854, "Create", "webform"),
        (12, 873732, "Status", "curator"),
    ]
    assert history[0].created == T0
    assert history[0].content.startswith("Study accession: PRJEB70011")
    assert history[1].content == ""  # no message text fetched for status changes


@pytest.mark.django_db
def test_conversation_is_stored_once_with_who_wrote_it():
    rt = FakeRT()
    rt.add(
        900201,
        "Analysis request",
        [
            create(900201, form()),
            correspond(
                900201, "curator", T0 + timedelta(hours=1), "Dear A. Researcher, …"
            ),
            Transaction(
                id=5,
                ticket_id=900201,
                type="Comment",
                created=T0 + timedelta(hours=2),
                creator="curator",
                content="Started assembly",
            ),
            Transaction(
                id=6,
                ticket_id=900201,
                type="Status",
                created=T0 + timedelta(hours=2),
                creator="curator",
            ),
            correspond(
                900201, "a.researcher@example.org", T0 + timedelta(days=1), "Any news?"
            ),
        ],
    )
    request, _ = sync_ticket(rt, 900201)
    sync_ticket(rt, 900201)  # a second sync does not duplicate messages

    kinds = list(request.messages.values_list("kind", flat=True))  # newest first
    assert kinds == ["from_requester", "comment", "to_requester", "request"]
    assert request.messages.first().content == "Any news?"


def test_rest_source_drops_nul_bytes_from_message_text():
    pages = {
        ("ticket/1/history", 1): {
            "pages": 1,
            "items": [
                {
                    "id": "11",
                    "Type": "Correspond",
                    "Created": "2026-11-30T09:00:00Z",
                    "ObjectId": "1",
                }
            ],
        },
        ("transaction/11/attachments", 1): {
            "pages": 1,
            "items": [{"ContentType": "text/plain", "Content": b64("Hello\x00 there")}],
        },
    }
    source = RestRTSource(client=FakeClient(pages), queue="emg_queue")
    assert source.history(1)[0].content == "Hello there"


def test_rest_source_uses_the_html_part_when_there_is_no_plain_text():
    pages = {
        ("ticket/1/history", 1): {
            "pages": 1,
            "items": [
                {
                    "id": "11",
                    "Type": "Comment",
                    "Created": "2026-11-30T09:00:00Z",
                    "ObjectId": "1",
                }
            ],
        },
        ("transaction/11/attachments", 1): {
            "pages": 1,
            "items": [
                {"ContentType": "multipart/alternative", "Content": ""},
                {
                    "ContentType": "text/html; charset=UTF-8",
                    "Content": b64("<p>Started <b>assembly</b></p>"),
                },
            ],
        },
    }
    assert (
        RestRTSource(client=FakeClient(pages), queue="q").history(1)[0].content
        == "Started assembly"
    )


def test_content_that_is_not_base64_is_kept_as_it_is():
    from analysis_requests.rt_sync import _decode_content

    assert (
        _decode_content(b64("Dear A. Researcher,\nthanks"))
        == "Dear A. Researcher,\nthanks"
    )
    raw = "<p>Sonya: this is for sponge work. We can cha</p>"
    assert (
        _decode_content(raw) == raw
    )  # was turned into noise by a lenient base64 decode
    assert _decode_content(b64("é")) == "é"


def test_message_texts_come_from_one_bulk_request_per_ticket():
    pages = {
        ("ticket/1/history", 1): {
            "pages": 1,
            "items": [
                {
                    "id": "11",
                    "Type": "Create",
                    "Created": "2026-11-30T09:00:00Z",
                    "ObjectId": "1",
                },
                {
                    "id": "12",
                    "Type": "Comment",
                    "Created": "2026-11-30T10:00:00Z",
                    "ObjectId": "1",
                },
                {
                    "id": "13",
                    "Type": "Status",
                    "Created": "2026-11-30T11:00:00Z",
                    "ObjectId": "1",
                },
            ],
        },
        ("ticket/1/attachments", 1): {
            "pages": 1,
            "items": [
                {
                    "TransactionId": {"type": "transaction", "id": "11"},
                    "ContentType": "text/plain",
                    "Content": b64("the form"),
                },
                {
                    "TransactionId": "12",
                    "ContentType": "text/html",
                    "Content": b64("<p>a comment</p>"),
                },
            ],
        },
    }
    client = FakeClient(pages)
    history = RestRTSource(client=client, queue="q").history(1)

    assert [t.content for t in history] == ["the form", "a comment", ""]
    requested = [
        (method, url.rsplit("/2.0/", 1)[1]) for method, url, *_ in client.session.calls
    ]
    assert requested == [
        ("POST", "ticket/1/attachments"),
        ("GET", "ticket/1/history"),
    ]  # no per-message requests
    assert client.session.calls[0][3] == [
        {"field": "Filename", "operator": "IS", "value": ""}
    ]  # bodies only


@pytest.mark.django_db
def test_queue_sync_skips_tickets_unchanged_in_rt():
    from analysis_requests.rt_sync import SKIPPED_TICKETS_ENTRY
    from kvstore.models import KeyValueStore

    rt = FakeRT()
    rt.add(1, "Analysis request: PRJEB1", [create(1, form("PRJEB1"))])
    rt.add(
        2, "Question about my data", [create(2, "Hello, how do I download my results?")]
    )
    for t in rt.tickets.values():
        t.last_updated = T0
    first = sync_queue(rt)
    assert (first.created, first.skipped, first.unchanged) == ([1], [2], [])

    second = sync_queue(rt)  # nothing changed in RT: neither ticket is read again
    assert (second.created, second.updated, second.skipped, second.unchanged) == (
        [],
        [],
        [],
        [1, 2],
    )

    rt.tickets[1].last_updated = T0 + timedelta(hours=1)  # a new email on the request
    third = sync_queue(rt)
    assert (third.updated, third.unchanged) == ([1], [2])
    assert AnalysisRequest.objects.get(
        rt_ticket_id=1
    ).rt_last_updated == T0 + timedelta(hours=1)

    assert sync_queue(rt, full=True).unchanged == []
    del rt.tickets[2]  # closed: forgotten
    sync_queue(rt)
    assert KeyValueStore.objects.get(pk=SKIPPED_TICKETS_ENTRY).value == {}
