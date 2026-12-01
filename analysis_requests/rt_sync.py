"""
Syncing RT tickets into AnalysisRequest rows. Read-only towards RT: nothing here posts, edits or replies.

- `RTSource` is what the sync needs from RT. `RestRTSource` implements it with RT's REST 2.0 API
  (`emgapiv2.rt`); tests use a fake.
- `sync_ticket` creates or updates the request for one ticket; `sync_queue` does every open ticket in the queue.

What a sync changes on an existing request:
- RT fields (subject, status, owner, merged tickets, parse warnings) and email times: always refreshed.
- The conversation (request form, emails, internal comments) is copied into RequestMessage rows.
- What the form says (study, requester, notes): only filled where still empty, so curators' corrections stay.
- Privacy and the analysis type: set when the request is created, then left to curators.

Requester names and emails are saved in the database but never logged: logs name ticket numbers only.
"""

from __future__ import annotations

import base64
import logging
from dataclasses import dataclass, field
from datetime import datetime
from datetime import timezone as dt_timezone
from typing import Any, Iterator, Optional, Protocol

from django.db import transaction
from django.utils import timezone
from django.utils.dateparse import parse_datetime

import ena.models
from analyses.models import Study
from analysis_requests.models import AnalysisRequest, RequestMessage
from analysis_requests.rt_parsing import (
    UNKNOWN,
    ParsedTicket,
    Transaction,
    email_times,
    html_to_text,
    merged_ticket_ids,
    message_kind,
    parse_ticket,
)

logger = logging.getLogger(__name__)

OPEN_STATUSES = ["new", "open", "stalled"]

# Transaction types whose message text we read: the request form, emails, internal comments.
TYPES_WITH_CONTENT = {"Create", "Correspond", "Comment"}


@dataclass
class RTTicket:
    id: int  # the surviving ticket number if the ticket was merged
    subject: str = ""
    status: str = ""
    owner: str = ""
    requestors: list[str] = field(default_factory=list)
    last_updated: Optional[datetime] = None


class RTSource(Protocol):
    def open_tickets(self) -> list[tuple[int, Optional[datetime]]]:
        """(ticket number, RT LastUpdated) of every open ticket in the queue."""

    def ticket(self, ticket_id: int) -> RTTicket: ...

    def history(self, ticket_id: int) -> list[Transaction]: ...


# --- RT REST 2.0 ---------------------------------------------------------------------------


def _name(value: Any) -> str:
    """REST 2.0 gives users as {"type": "user", "id": "<name>", "_url": …}; plain strings pass through."""
    if isinstance(value, dict):
        return str(value.get("id") or value.get("Name") or "")
    return str(value or "")


def _datetime(value: Any) -> Optional[datetime]:
    if not value:
        return None
    parsed = parse_datetime(str(value).replace(" ", "T", 1))
    if parsed and timezone.is_naive(parsed):
        parsed = parsed.replace(tzinfo=dt_timezone.utc)  # RT gives times in UTC
    return parsed


def _decode_content(content: str) -> str:
    """
    RT REST 2.0 usually sends attachment content base64-encoded, but not always (some HTML comments arrive as
    plain text). Decode only strictly valid base64 that gives valid UTF-8; anything else is the text itself.
    """
    compact = "".join(str(content).split())
    try:
        return base64.b64decode(compact, validate=True).decode("utf-8")
    except ValueError:  # binascii.Error and UnicodeDecodeError are ValueErrors
        return str(content)


class RestRTSource:
    """
    RT through the REST 2.0 client in `emgapiv2.rt` (token from config).

    python-rt's `get_ticket_history` leaves out the message text and the ticket each transaction belongs to
    (needed for merged tickets), so history and attachments are read with the client's own HTTP session.
    """

    def __init__(self, client=None, queue: Optional[str] = None):
        if client is None or queue is None:
            from emgapiv2.rt import (  # builds the client from config on import
                rt_client,
                rt_config,
            )

            client = client or rt_client
            queue = queue or rt_config.analysis_requests_queue
        self.client = client
        self.queue = queue

    def open_tickets(self) -> list[tuple[int, Optional[datetime]]]:
        query = " OR ".join(f"Status='{s}'" for s in OPEN_STATUSES)
        found = self.client.search(
            queue=self.queue, raw_query=query, query_format=["LastUpdated"]
        )
        return [(int(t["id"]), _datetime(t.get("LastUpdated"))) for t in found]

    def ticket(self, ticket_id: int) -> RTTicket:
        t = self.client.get_ticket(ticket_id)
        return RTTicket(
            id=int(t.get("id") or ticket_id),
            subject=t.get("Subject") or "",
            status=t.get("Status") or "",
            owner=_name(t.get("Owner")),
            requestors=[
                _name(r) for r in t.get("Requestor") or t.get("Requestors") or []
            ],
            last_updated=_datetime(t.get("LastUpdated")),
        )

    def history(self, ticket_id: int) -> list[Transaction]:
        texts = self._ticket_texts(
            ticket_id
        )  # every message body of the ticket in one request
        out = []
        for item in self._paged(
            f"ticket/{ticket_id}/history",
            {"fields": "Type,Creator,Created,ObjectId", "fields[Creator]": "Name"},
        ):
            tx_type = item.get("Type") or ""
            tx_id = int(item["id"])
            content = ""
            if tx_type in TYPES_WITH_CONTENT:
                # Fallback per message, should a message be missing from the bulk answer.
                content = texts[tx_id] if tx_id in texts else self._text(tx_id)
            out.append(
                Transaction(
                    id=tx_id,
                    ticket_id=int(_name(item.get("ObjectId")) or ticket_id),
                    type=tx_type,
                    created=_datetime(item.get("Created")),
                    creator=_name(item.get("Creator")),
                    content=content,
                )
            )
        return out

    def _ticket_texts(self, ticket_id: int) -> dict[int, str]:
        """Message text per transaction id, from all the ticket's message bodies (attached files left out)."""
        parts: dict[int, dict[str, str]] = {}
        for att in self._paged(
            f"ticket/{ticket_id}/attachments",
            {"fields": "ContentType,Content,TransactionId"},
            json_filter=MESSAGE_BODIES_ONLY,
        ):
            tx_id = int(_name(att.get("TransactionId")) or 0)
            if tx_id:
                _add_part(parts.setdefault(tx_id, {}), att)
        return {tx_id: _part_text(p) for tx_id, p in parts.items()}

    def _text(self, transaction_id: int) -> str:
        """The message text of one transaction."""
        found: dict[str, str] = {}
        for att in self._paged(
            f"transaction/{transaction_id}/attachments",
            {"fields": "ContentType,Content"},
        ):
            _add_part(found, att)
        return _part_text(found)

    def _paged(self, selector: str, params: dict, json_filter=None) -> Iterator[dict]:
        page = 1
        while True:
            response = self.client.session.request(
                "POST" if json_filter is not None else "GET",
                f"{self.client.url}{selector}",
                params={**params, "page": page, "per_page": 100},
                json=json_filter,
            )
            response.raise_for_status()
            data = response.json()
            yield from data.get("items", [])
            if page >= int(data.get("pages") or 1):
                return
            page += 1


# Attachments with no file name: the message bodies (an RT REST 2.0 search filter, read-only).
MESSAGE_BODIES_ONLY = [{"field": "Filename", "operator": "IS", "value": ""}]


def _add_part(parts: dict[str, str], att: dict):
    """Keeps the first text/plain and text/html part of a message."""
    content_type = str(att.get("ContentType", "")).split(";")[0].strip().lower()
    if (
        content_type in ("text/plain", "text/html")
        and att.get("Content")
        and content_type not in parts
    ):
        parts[content_type] = _decode_content(att["Content"])


def _part_text(parts: dict[str, str]) -> str:
    """The plain-text part, else the HTML part converted to text."""
    if "text/plain" in parts:
        text = parts["text/plain"]
    elif "text/html" in parts:
        text = html_to_text(parts["text/html"])
    else:
        text = ""
    return text.replace("\x00", "")  # PostgreSQL text cannot hold NUL bytes


# --- Sync ----------------------------------------------------------------------------------


@dataclass
class SyncResult:
    created: list[int] = field(default_factory=list)
    updated: list[int] = field(default_factory=list)
    skipped: list[int] = field(default_factory=list)  # not an analysis request
    failed: list[int] = field(default_factory=list)
    unchanged: list[int] = field(
        default_factory=list
    )  # not read again: no change in RT since the last sync


def is_analysis_request(parsed: ParsedTicket) -> bool:
    """A ticket with a request form, or with a study accession or MGnify study in its subject."""
    return parsed.has_form or bool(parsed.accession or parsed.mgys)


def _find_existing(ticket_id: int, merged: list[int]) -> Optional[AnalysisRequest]:
    request = AnalysisRequest.objects.filter(rt_ticket_id=ticket_id).first()
    if request or not merged:
        return request
    # The ticket was merged in RT since we saved it: keep the request, under the surviving number.
    request = (
        AnalysisRequest.objects.filter(rt_ticket_id__in=merged)
        .order_by("created_at")
        .first()
    )
    if request:
        request.rt_ticket_id = ticket_id
    return request


def _fill(request: AnalysisRequest, name: str, value: Optional[str]):
    if value and not getattr(request, name):
        setattr(request, name, value)


def _link_studies(request: AnalysisRequest, parsed: ParsedTicket):
    if not request.ena_study_id and request.study_accession:
        request.ena_study = (
            ena.models.Study.objects.get_ena_study(request.study_accession) or None
        )
    if not request.study_id:
        if parsed.mgys:
            request.study = Study.objects.filter(accession=parsed.mgys).first()
        elif request.ena_study_id:
            request.study = Study.objects.filter(
                ena_study_id=request.ena_study_id
            ).first()


def _save_messages(
    request: AnalysisRequest, history: list[Transaction], requestors: list[str]
):
    """Copies the conversation (request, emails, comments) into RequestMessage rows, updating ones seen before."""
    for t in history:
        kind = message_kind(t, requestors)
        if not kind:
            continue
        RequestMessage.objects.update_or_create(
            rt_transaction_id=t.id,
            defaults=dict(
                request=request,
                rt_ticket_id=t.ticket_id,
                kind=kind,
                author=t.creator[:200],
                sent_at=t.created,
                content=t.content,
            ),
        )


def sync_ticket(
    source: RTSource, ticket_id: int, create: bool = True
) -> tuple[Optional[AnalysisRequest], str]:
    """
    Creates or updates the request for one ticket.

    :returns: (request, "created" | "updated" | "skipped"). Skipped means the ticket does not look like an
              analysis request (and there is no request for it yet), or `create` is False and there is none.
    """
    ticket = source.ticket(ticket_id)
    history = source.history(ticket.id)
    parsed = parse_ticket(ticket.id, ticket.subject, history)
    merged = merged_ticket_ids(history, ticket.id)

    with transaction.atomic():
        request = _find_existing(ticket.id, merged)
        is_new = request is None
        if is_new:
            if not create or not is_analysis_request(parsed):
                return None, "skipped"
            request = AnalysisRequest(
                rt_ticket_id=ticket.id, is_private=parsed.privacy == "private"
            )

        request.rt_merged_ticket_ids = merged
        request.rt_subject = ticket.subject[:255]
        request.rt_status = ticket.status
        request.rt_owner = ticket.owner
        request.rt_synced_at = timezone.now()
        request.rt_last_updated = ticket.last_updated
        request.rt_parse_warnings = parsed.warnings

        _fill(request, "study_accession", parsed.accession)
        _fill(request, "requester_name", parsed.requester_name)
        _fill(request, "requester_email", parsed.email)
        _fill(request, "webin_submitter", parsed.webin)
        _fill(request, "requester_notes", parsed.notes)
        _link_studies(request, parsed)

        times = email_times(history, ticket.requestors)
        if times.last_requester_email_at and (
            not request.last_requester_email_at
            or times.last_requester_email_at > request.last_requester_email_at
        ):
            request.record_requester_email(times.last_requester_email_at, save=False)
        if times.last_staff_reply_at:
            request.record_staff_reply(times.last_staff_reply_at, save=False)

        request.save()
        _save_messages(request, history, ticket.requestors)

        if parsed.type != UNKNOWN and not request.requested_analyses.exists():
            request.requested_analyses.create(analysis_type=parsed.type)

    return request, "created" if is_new else "updated"


# Tickets that are not analysis requests have no AnalysisRequest to remember when they were read:
# their RT LastUpdated is kept here, so unchanged ones are not read again either.
SKIPPED_TICKETS_ENTRY = "analysis_requests.rt_sync.skipped_tickets"


def sync_queue(source: Optional[RTSource] = None, full: bool = False) -> SyncResult:
    """
    Syncs the open tickets of the requests queue. Tickets whose RT "last updated" time has not changed since they
    were last read are skipped, unless `full`. One failing ticket does not stop the others.
    """
    from kvstore.models import KeyValueStore

    source = source or RestRTSource()
    result = SyncResult()
    tickets = source.open_tickets()
    known = dict(
        AnalysisRequest.objects.filter(
            rt_ticket_id__in=[t for t, _ in tickets]
        ).values_list("rt_ticket_id", "rt_last_updated")
    )
    stored = KeyValueStore.objects.filter(pk=SKIPPED_TICKETS_ENTRY).first()
    not_requests: dict[str, str] = dict(stored.value) if stored else {}

    for ticket_id, last_updated in tickets:
        seen = known.get(ticket_id) or _datetime(not_requests.get(str(ticket_id)))
        if not full and last_updated and seen == last_updated:
            result.unchanged.append(ticket_id)
            continue
        try:
            _, outcome = sync_ticket(source, ticket_id)
        except (
            Exception
        ) as e:  # noqa: BLE001 - logged, and the other tickets still sync
            # Only the error type: messages can quote ticket content (requester data).
            logger.warning(f"RT sync of ticket {ticket_id} failed: {type(e).__name__}")
            logger.debug("RT sync failure details", exc_info=True)
            result.failed.append(ticket_id)
            continue
        getattr(result, outcome).append(ticket_id)
        if outcome == "skipped" and last_updated:
            not_requests[str(ticket_id)] = last_updated.isoformat()

    open_ids = {str(t) for t, _ in tickets}
    KeyValueStore.objects.update_or_create(
        pk=SKIPPED_TICKETS_ENTRY,
        defaults={"value": {t: at for t, at in not_requests.items() if t in open_ids}},
    )
    logger.info(
        f"RT sync: {len(result.created)} created, {len(result.updated)} updated, "
        f"{len(result.unchanged)} unchanged, {len(result.skipped)} not requests, {len(result.failed)} failed"
    )
    return result
