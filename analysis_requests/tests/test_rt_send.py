"""Sending to RT, against a fake client: nothing here talks to a real RT."""

import pytest

from analysis_requests import rt_send
from analysis_requests.models import AnalysisRequest


class FakeClient:
    def __init__(self, fail=None):
        self.calls = []
        self.fail = fail

    def _do(self, name, *args, **kwargs):
        self.calls.append((name, args, kwargs))
        if self.fail == name:
            raise ConnectionError("RT down")
        return True

    def reply(self, ticket, content=""):
        return self._do("reply", ticket, content=content)

    def comment(self, ticket, content=""):
        return self._do("comment", ticket, content=content)

    def edit_ticket(self, ticket, **kwargs):
        return self._do("edit_ticket", ticket, **kwargs)


@pytest.fixture
def req(db):
    request = AnalysisRequest.objects.create(
        rt_ticket_id=900201, study_accession="PRJEB1", requester_name="A. Researcher"
    )
    request.requested_analyses.create(analysis_type="amplicon")
    return request


def test_reply_records_our_reply_resolves_and_resyncs(req):
    client, resynced = FakeClient(), []
    result = rt_send.send(
        req,
        "reply",
        "Dear A. Researcher, …",
        resolve=True,
        template_id="finished-public",
        client=client,
        resync=resynced.append,
    )

    assert [c[0] for c in client.calls] == ["reply", "edit_ticket"]
    assert client.calls[0][1] == (900201,) and client.calls[1][2] == {
        "Status": "resolved"
    }
    assert (result.resolved, result.synced, resynced) == (True, True, [req])
    req.refresh_from_db()
    assert req.last_staff_reply_at is not None
    assert req.requested_analyses.get().finished_email_sent_at is not None


def test_comment_does_not_count_as_a_reply_and_never_resolves(req):
    client = FakeClient()
    rt_send.send(
        req,
        "comment",
        "Started assembly",
        resolve=True,
        client=client,
        resync=lambda r: None,
    )
    assert [c[0] for c in client.calls] == ["comment"]
    req.refresh_from_db()
    assert req.last_staff_reply_at is None


@pytest.mark.parametrize(
    "kind, text, message",
    [
        ("reply", "  ", "the text is empty"),
        ("reply", "Dear [[name]],", "placeholders"),
        ("email", "Hi", "Choose reply or internal comment"),
    ],
)
def test_nothing_is_sent_when_the_input_is_not_ready(req, kind, text, message):
    client = FakeClient()
    with pytest.raises(rt_send.SendError, match=message):
        rt_send.send(req, kind, text, client=client)
    assert client.calls == []


def test_rt_failure_is_reported_and_nothing_recorded(req):
    with pytest.raises(rt_send.SendError, match="Nothing was sent"):
        rt_send.send(req, "reply", "Dear A,", client=FakeClient(fail="reply"))
    req.refresh_from_db()
    assert req.last_staff_reply_at is None


def test_resync_failure_still_reports_the_send(req):
    def broken(request):
        raise ConnectionError("RT down")

    result = rt_send.send(req, "reply", "Dear A,", client=FakeClient(), resync=broken)
    assert result.synced is False


def test_no_token_means_no_sending(req, settings, monkeypatch):
    monkeypatch.setattr(settings.EMG_CONFIG.rt, "token", None)
    with pytest.raises(rt_send.SendError, match="EMG_RT__TOKEN"):
        rt_send.send(req, "reply", "Dear A,")
