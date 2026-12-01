"""
Sending from the request page to RT: a reply to the requester (RT emails it to the ticket's requestors) or an
internal comment, optionally resolving the ticket. This is the only code here that writes to RT, and it runs only
when a curator clicks Send on the request page.

RT records the message under the account of the configured token (EMG_RT__TOKEN). Afterwards the ticket is
synced again, so the conversation, email times and RT status on the page match RT.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

from django.conf import settings
from django.utils import timezone

from analysis_requests.models import AnalysisRequest

logger = logging.getLogger(__name__)

REPLY, COMMENT = "reply", "comment"


class SendError(Exception): ...


@dataclass
class SendResult:
    resolved: bool
    synced: bool  # whether the page was refreshed from RT afterwards


def _client():
    if not settings.EMG_CONFIG.rt.token:
        raise SendError("RT is not configured here: set EMG_RT__TOKEN for the app.")
    from emgapiv2.rt import rt_client  # built from config on import

    return rt_client


def send(
    request: AnalysisRequest,
    kind: str,
    text: str,
    resolve: bool = False,
    template_id: Optional[str] = None,
    client=None,
    resync=None,
) -> SendResult:
    """
    :param kind: "reply" (emailed to the requester) or "comment" (internal).
    :param resolve: also set the RT ticket to resolved (replies only).
    :param template_id: the template the text started from; "finished-*" records the finished email.
    :param client: python-rt REST 2.0 client (default: emgapiv2.rt); :param resync: called after sending.
    """
    if kind not in (REPLY, COMMENT):
        raise SendError("Choose reply or internal comment.")
    text = (text or "").strip()
    if not text:
        raise SendError("Nothing to send: the text is empty.")
    if kind == REPLY and "[[" in text:
        raise SendError("The reply still has [[…]] placeholders: fill them in first.")
    client = client or _client()
    ticket = request.rt_ticket_id

    try:
        sent = (
            client.reply(ticket, content=text)
            if kind == REPLY
            else client.comment(ticket, content=text)
        )
    except Exception as e:  # noqa: BLE001 - shown to the curator, nothing was sent
        logger.warning(
            f"Sending {kind} to RT ticket {ticket} failed: {type(e).__name__}"
        )
        raise SendError(
            f"RT did not accept the {kind} ({type(e).__name__}). Nothing was sent."
        ) from e
    if sent is False:
        raise SendError(f"RT did not accept the {kind}. Nothing was sent.")

    resolved = False
    if kind == REPLY:
        request.record_staff_reply(timezone.now(), save=False)
        if template_id and template_id.startswith("finished"):
            now = timezone.now()
            request.requested_analyses.filter(
                finished_email_sent_at__isnull=True
            ).update(finished_email_sent_at=now)
        request.save()
        if resolve:
            try:
                resolved = client.edit_ticket(ticket, Status="resolved") is not False
            except (
                Exception
            ) as e:  # noqa: BLE001 - the reply went out; only resolving failed
                logger.warning(
                    f"Resolving RT ticket {ticket} failed: {type(e).__name__}"
                )

    synced = False
    try:
        if resync is None:
            from analysis_requests.rt_sync import RestRTSource, sync_ticket

            queue = settings.EMG_CONFIG.rt.analysis_requests_queue
            sync_ticket(RestRTSource(client=client, queue=queue), ticket)
        else:
            resync(request)
        synced = True
    except (
        Exception
    ) as e:  # noqa: BLE001 - the message went out; the page refreshes on the next sync
        logger.warning(
            f"Re-sync of RT ticket {ticket} after sending failed: {type(e).__name__}"
        )
    logger.info(
        f"Sent {kind} to RT ticket {ticket}{' and resolved it' if resolved else ''}"
    )
    return SendResult(resolved, synced)
