"""
Reading analysis requests out of RT tickets. Ported from the MGnify RT Helper extension (`lib/parse.js`).

Pure functions over plain values (no database, no network), so they can be tested with fixtures.
`analysis_requests.rt_sync` fetches the tickets and saves what these functions return.
"""

from __future__ import annotations

import html
import html.parser
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Iterable, Optional, Sequence

STUDY_ACCESSION_RE = re.compile(r"\b(PRJ[EDN][A-Z]\d+|[EDS]RP\d+)\b")
MGYS_RE = re.compile(r"\bMGYS\d+\b")
EMAIL_RE = re.compile(r"[^\s;<>]+@[^\s;<>]+\.[A-Za-z]{2,}")
WEBIN_RE = re.compile(r"Webin-\d+", re.IGNORECASE)

FORM_LABELS = [
    "Study accession",
    "Analysis type",
    "Requester name",
    "Email",
    "Webin",
    "Additional notes",
]

# Analysis types, as in RequestedAnalysis.AnalysisType. "assembly_analysis" (existing assemblies) is never
# requested on the form: curators choose it.
AMPLICON = "amplicon"
RAW_READS = "raw_reads"
ASSEMBLY = "assembly"
UNKNOWN = "unknown"


def is_study_accession(text: Optional[str]) -> bool:
    return bool(re.fullmatch(r"PRJ[EDN][A-Z]\d+|[EDS]RP\d+", (text or "").strip()))


def detect_type(text: Optional[str]) -> str:
    """Analysis type from the form's "Analysis type" or the ticket subject."""
    t = text or ""
    if re.search(r"assembly\s*(\+|&|and)\s*analysis", t, re.IGNORECASE):
        return ASSEMBLY  # "Assembly and analysis"; older forms "Assembly+Analysis"
    if re.search(r"amplicon|metabarcoding", t, re.IGNORECASE):
        return AMPLICON
    if re.search(r"metagenomic|metatranscriptomic|raw-reads", t, re.IGNORECASE):
        return RAW_READS
    return UNKNOWN


def clean_name(name: Optional[str]) -> Optional[str]:
    """Requester name without the trailing full stop(s) people often type ("Jane Doe." -> "Jane Doe")."""
    return re.sub(r"[\s.]+$", "", name or "") or None


@dataclass
class RequestForm:
    """What the web request form says. `recognised` is False for messages that are not the form."""

    accession: Optional[str] = None
    mgys: Optional[str] = None
    privacy: Optional[str] = None  # "public" | "private"
    analysis_type: Optional[str] = None  # the form's free text
    requester_name: Optional[str] = None
    email: Optional[str] = None
    webin: Optional[str] = None
    notes: str = ""
    recognised: bool = False

    @property
    def type(self) -> str:
        return detect_type(self.analysis_type)


def parse_request_form(body: Optional[str]) -> RequestForm:
    """
    The web form produces one line like
    "Study accession: X;Public;Analysis type: …;Requester name: …;Email: a@b.cWebin: Webin-1;Additional notes: …".
    "Email" and "Webin" are not always separated by ";", so each value is cut at the next known label.
    """
    text = re.sub(r"\r\n?", "\n", body or "")
    hits = []
    for label in FORM_LABELS:
        m = re.search(label.replace(" ", r"\s+") + r"\s*:", text, re.IGNORECASE)
        if m:
            hits.append((m.start(), m.end(), label))
    hits.sort()
    fields: dict[str, str] = {}
    for i, (_, end, label) in enumerate(hits):
        stop = hits[i + 1][0] if i + 1 < len(hits) else len(text)
        fields[label] = re.sub(r"^[\s;]+|[\s;]+$", "", text[end:stop])

    if re.search(r"(^|;)\s*Private\s*(;|$)", text, re.MULTILINE):
        privacy = "private"
    elif re.search(r"(^|;)\s*Public\s*(;|$)", text, re.MULTILINE):
        privacy = "public"
    else:
        privacy = None

    study_field = fields.get("Study accession", "")
    accession = STUDY_ACCESSION_RE.search(study_field)
    mgys = MGYS_RE.search(study_field)  # some requesters give the MGnify study id
    email = EMAIL_RE.search(fields.get("Email", ""))
    webin = WEBIN_RE.search(fields.get("Webin", ""))
    return RequestForm(
        accession=accession.group(1) if accession else None,
        mgys=mgys.group(0) if mgys else None,
        privacy=privacy,
        analysis_type=fields.get("Analysis type") or None,
        requester_name=clean_name(fields.get("Requester name")),
        email=email.group(0) if email else None,
        webin=(
            re.sub(r"^webin", "Webin", webin.group(0), flags=re.IGNORECASE)
            if webin
            else None
        ),
        notes=fields.get("Additional notes", ""),
        recognised=len(hits) >= 2,
    )


@dataclass
class Transaction:
    """One RT history entry. `ticket_id` is the ticket it was made on: merged tickets keep their own number."""

    id: int
    ticket_id: int
    type: str  # Create, Correspond, Comment, Status, …
    created: Optional[datetime] = None
    creator: str = ""  # RT user name, usually the email address for requesters
    content: str = ""


@dataclass
class TicketForm:
    ticket_id: int
    created: Optional[datetime]
    form: RequestForm


def request_forms(history: Iterable[Transaction]) -> list[TicketForm]:
    """Every request form in a ticket's history, oldest first. Merged tickets bring one per original ticket."""
    forms = [
        TicketForm(t.ticket_id, t.created, parse_request_form(t.content))
        for t in history
        if t.type == "Create"
    ]
    return [f for f in forms if f.form.recognised]


def choose_form(forms: Sequence[TicketForm], ticket_id: int) -> RequestForm:
    """
    The request described by the ticket: the form of the ticket itself (the one others were merged into, if any).
    Only when that ticket has no form are the merged tickets' forms combined.
    """
    own = [f for f in forms if f.ticket_id == ticket_id]
    if own:
        return own[-1].form
    return combine_forms(forms) if forms else RequestForm()


def combine_forms(forms: Sequence[TicketForm]) -> RequestForm:
    """
    One form from several: each field from the newest form that has it (the type from the newest form whose
    analysis type is recognised, so a bare "Analysis" does not hide an earlier "Assembly+Analysis");
    notes from all forms, identical ones once.
    """
    if len(forms) == 1:
        return forms[0].form
    newest = [f.form for f in reversed(forms)]
    out = RequestForm(recognised=True)
    for name in ["accession", "mgys", "privacy", "requester_name", "email", "webin"]:
        setattr(
            out,
            name,
            next((getattr(f, name) for f in newest if getattr(f, name)), None),
        )
    typed = next((f for f in newest if f.type != UNKNOWN), None) or next(
        (f for f in newest if f.analysis_type), None
    )
    out.analysis_type = typed.analysis_type if typed else None

    # Identical notes (ignoring case and spacing) once: without ticket numbers when every form has it,
    # else prefixed with the tickets that have it ("#1, #2: …").
    groups: dict[str, dict] = {}
    for f in reversed(forms):
        text = (f.form.notes or "").strip()
        if not text:
            continue
        norm = re.sub(r"\s+", " ", text).lower()
        groups.setdefault(norm, {"text": text, "tickets": []})["tickets"].append(
            f"#{f.ticket_id}"
        )
    values = list(groups.values())
    if len(values) == 1 and len(values[0]["tickets"]) == len(forms):
        out.notes = values[0]["text"]
    else:
        out.notes = "\n\n".join(
            f"{', '.join(g['tickets'])}: {g['text']}" for g in values
        )
    return out


def form_differences(forms: Sequence[TicketForm]) -> list[str]:
    """Fields the forms disagree on (known values only): "accession", "type", "privacy"."""
    getters = [
        ("accession", lambda f: f.accession or f.mgys),
        ("type", lambda f: f.type),
        ("privacy", lambda f: f.privacy),
    ]
    out = []
    for name, get in getters:
        values = {get(f.form) for f in forms} - {None, "", UNKNOWN}
        if len(values) > 1:
            out.append(name)
    return out


@dataclass
class ParsedTicket:
    ticket_id: int
    subject: str
    accession: Optional[str]
    mgys: Optional[str]
    privacy: str  # "public" | "private"
    type: str  # amplicon | raw_reads | assembly | unknown
    requester_name: Optional[str]
    email: Optional[str]
    webin: Optional[str]
    notes: str
    has_form: bool = False
    warnings: list[str] = field(default_factory=list)


def parse_ticket(
    ticket_id: int, subject: str, history: Sequence[Transaction] = ()
) -> ParsedTicket:
    """The request described by a ticket: its form(s), with the subject line as fallback."""
    forms = request_forms(history)
    form = choose_form(forms, ticket_id)
    subj = subject or ""

    # "… request: PRJEB1", else any study accession in the subject ("Re: … Study ERP108804 (MGYS…)").
    after = re.search(r"request:\s*(\S+)", subj, re.IGNORECASE)
    subj_acc = STUDY_ACCESSION_RE.search(after.group(1)) if after else None
    subj_acc = subj_acc or STUDY_ACCESSION_RE.search(subj)
    subj_accession = subj_acc.group(1) if subj_acc else None
    if re.match(r"\s*private\b", subj, re.IGNORECASE):
        subj_privacy = "private"
    elif re.match(r"\s*public\b", subj, re.IGNORECASE):
        subj_privacy = "public"
    else:
        subj_privacy = None
    analysis_type = form.type if form.type != UNKNOWN else detect_type(subj)

    warnings = []
    if form.accession and subj_accession and form.accession != subj_accession:
        warnings.append(
            f"Subject says {subj_accession} but the form says {form.accession}."
        )
    if not forms:
        warnings.append("No request form recognised in the ticket — check it manually.")
    for diff in form_differences(forms):
        warnings.append(f"The merged tickets' forms disagree on {diff}.")

    subj_mgys = MGYS_RE.search(subj)
    return ParsedTicket(
        ticket_id=ticket_id,
        subject=subj,
        accession=form.accession or subj_accession,
        mgys=form.mgys or (subj_mgys.group(0) if subj_mgys else None),
        privacy=form.privacy or subj_privacy or "public",
        type=analysis_type,
        requester_name=form.requester_name,
        email=form.email,
        webin=form.webin,
        notes=form.notes,
        has_form=bool(forms),
        warnings=warnings,
    )


def public_subject(subject: Optional[str]) -> Optional[str]:
    """ "Private Analysis … request: X" -> "Public Analysis … request: X"; None if it does not start with "Private"."""
    s = subject or ""
    if not re.match(r"\s*private\b", s, re.IGNORECASE):
        return None
    return re.sub(r"^(\s*)private\b", r"\1Public", s, count=1, flags=re.IGNORECASE)


def merged_ticket_ids(history: Iterable[Transaction], ticket_id: int) -> list[int]:
    """Numbers of tickets merged into this one (their transactions keep their original ticket number)."""
    seen: list[int] = []
    for t in history:
        if t.ticket_id and t.ticket_id != ticket_id and t.ticket_id not in seen:
            seen.append(t.ticket_id)
    return seen


def strip_quoted(text: Optional[str]) -> str:
    """
    Drop the quoted earlier message from an email or comment: everything from the first
    "On <date>, <someone> wrote:" line (or, without one, from the first "> " line).
    """
    lines = (text or "").split("\n")
    cut = next(
        (
            i
            for i, line in enumerate(lines)
            if re.match(r"^\s*On .{3,200}wrote:\s*$", line, re.IGNORECASE)
        ),
        None,
    )
    if cut is None:
        cut = next(
            (i for i, line in enumerate(lines) if re.match(r"^\s*>", line)), None
        )
    return "\n".join(lines if cut is None else lines[:cut]).strip()


@dataclass
class EmailTimes:
    last_requester_email_at: Optional[datetime]
    last_staff_reply_at: Optional[datetime]


def message_kind(t: Transaction, requestors: Iterable[str]) -> Optional[str]:
    """
    What a transaction is in the conversation: "request" (the ticket's creation, usually the request form),
    "from_requester", "to_requester", "comment", or None for everything else (status changes, …).

    A "Correspond" is from the requester if its creator is one of the ticket's requestors, else it is our reply.
    """
    if t.type == "Create":
        return "request"
    if t.type == "Comment":
        return "comment"
    if t.type == "Correspond":
        people = {r.strip().lower() for r in requestors if r}
        return (
            "from_requester" if t.creator.strip().lower() in people else "to_requester"
        )
    return None


def email_times(
    history: Iterable[Transaction], requestors: Iterable[str]
) -> EmailTimes:
    """
    When the requester last wrote, and when we last replied.

    The ticket's creation (the request form) counts as an email from the requester, whoever RT recorded as its
    creator. Comments are internal and count as neither.
    """
    requestors = list(requestors)
    last_requester = last_staff = None
    for t in history:
        if not t.created:
            continue
        kind = message_kind(t, requestors)
        if kind in ("request", "from_requester"):
            last_requester = max(filter(None, [last_requester, t.created]))
        elif kind == "to_requester":
            last_staff = max(filter(None, [last_staff, t.created]))
    return EmailTimes(last_requester, last_staff)


class _HTMLText(html.parser.HTMLParser):
    BLOCKS = {
        "p",
        "div",
        "br",
        "li",
        "tr",
        "h1",
        "h2",
        "h3",
        "h4",
        "blockquote",
        "pre",
        "ul",
        "ol",
        "table",
    }
    SKIP = {"style", "script", "head", "title"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.links: list[Optional[str]] = []
        self.skipping = 0

    def handle_starttag(self, tag, attrs):
        if tag in self.SKIP:
            self.skipping += 1
        elif tag == "br":
            self.parts.append("\n")
        elif tag in self.BLOCKS:
            self.parts.append("\n\n" if tag == "p" else "\n")
        if tag == "li":
            self.parts.append("- ")
        if tag == "a":
            self.links.append(dict(attrs).get("href"))
            self.link_start = len(self.parts)

    def handle_endtag(self, tag):
        if tag in self.SKIP:
            self.skipping = max(0, self.skipping - 1)
        elif tag == "a" and self.links:
            href = self.links.pop()
            label = "".join(
                self.parts[getattr(self, "link_start", len(self.parts)) :]
            ).strip()
            if href and not href.startswith("mailto:") and href not in label:
                self.parts.append(f" ({href})")
        elif tag in self.BLOCKS and tag not in (
            "br",
            "li",
        ):  # a list item's new line comes from the next <li>
            self.parts.append("\n\n" if tag == "p" else "\n")

    def handle_data(self, data):
        if not self.skipping:
            self.parts.append(re.sub(r"\s+", " ", data))


def html_to_text(markup: Optional[str]) -> str:
    """Readable plain text from an HTML email or comment (RT's editor sends some messages as HTML only)."""
    parser = _HTMLText()
    parser.feed(markup or "")
    parser.close()
    text = "".join(parser.parts).replace("\xa0", " ")
    text = re.sub(r"[ \t]*\n[ \t]*", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()
