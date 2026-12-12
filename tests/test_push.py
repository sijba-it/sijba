"""Push notifications: per-channel switch, endpoint validation, generic text, dead endpoints."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

import core.push as push
import core.reply as reply
import core.web.api as api

URL = "https://push.sijba.eu/p/abc123"


@pytest.fixture
def sent(monkeypatch):
    class Calls(list):
        codes = {"code": 202}

    calls = Calls()
    codes = calls.codes

    def fake_post(url, payload):
        calls.append((url, payload))
        return codes["code"]

    monkeypatch.setattr(push, "_post", fake_post)
    # run inline instead of on the thread pool
    monkeypatch.setattr(push._pool, "submit", lambda fn, *a: fn(*a))
    return calls


def deliver(channel="cursor:x", source="app", text="geheimer Text"):
    reply.deliver(text=text, source=source, source_meta={}, channel=channel,
                  parent_id="p1", handler_id="h")


def test_nothing_sent_until_channel_is_switched_on(db, sent):
    push.add_endpoint("iphone", URL, "iPhone")
    deliver()
    assert sent == []
    push.set_channel("cursor:x", True)
    deliver()
    assert len(sent) == 1 and sent[0][0] == URL


def test_text_is_generic_unless_opted_in(db, sent):
    push.add_endpoint("iphone", URL)
    push.set_channel("cursor:x", True)
    deliver()
    assert sent[0][1]["body"] == "New reply" and "geheim" not in str(sent[0][1])
    push.set_settings(include_text=True)
    deliver()
    assert sent[1][1]["body"] == "geheimer Text"


def test_webhook_source_can_be_switched_on(db, sent):
    push.add_endpoint("iphone", URL)
    push.set_channel("webhook:voice", True)
    deliver(channel="whatever", source="webhook:voice")
    assert len(sent) == 1


def test_streamed_chunks_never_notify(db, sent):
    push.add_endpoint("iphone", URL)
    push.set_channel("cursor:x", True)
    reply.deliver(text="teil", source="app", source_meta={}, channel="cursor:x",
                  parent_id="p1", handler_id="h", event="reply_chunk", final=False)
    assert sent == []


def test_gone_endpoint_is_removed(db, sent):
    push.add_endpoint("iphone", URL)
    push.set_channel("cursor:x", True)
    sent.codes["code"] = 410
    deliver()
    assert push.endpoints() == {}


@pytest.mark.parametrize("url", [
    "http://push.sijba.eu/p/x", "https://evil.example/p/x", "https://push.sijba.eu/other",
    "https://user:pw@push.sijba.eu/p/x", "https://push.sijba.eu/p/x?a=1",
    "https://push.sijba.eu.evil.example/p/x", "https://127.0.0.1/p/x", None, "",
])
def test_rejects_urls_that_are_not_the_relay(db, url):
    with pytest.raises(ValueError):
        push.add_endpoint("d", url)


def test_custom_relay_host(db, monkeypatch):
    monkeypatch.setenv("PUSH_RELAY_HOSTS", "push.example.org")
    push.add_endpoint("d", "https://push.example.org/p/x")
    with pytest.raises(ValueError):
        push.add_endpoint("d", URL)


def test_http_api(tmp_path, db, sent):
    api.configure(auth_token="tok", webhook_token="hook", config_dir=tmp_path, upload_dir=tmp_path)
    with TestClient(api.app) as c:
        c.headers.update({"Authorization": "Bearer tok"})
        assert c.put("/api/push/endpoints/iphone", json={"url": URL, "name": "iPhone"}).status_code == 200
        assert c.put("/api/push/endpoints/bad", json={"url": "https://evil.example/p/x"}).status_code == 422
        assert c.put("/api/push/channels/cursor:x", json={"enabled": True}).status_code == 200
        st = c.get("/api/push").json()
        assert st["endpoints"] == [{"id": "iphone", "name": "iPhone"}]  # the URL (a capability) is not echoed
        assert st["channels"] == {"cursor:x": True}
        assert c.delete("/api/push/endpoints/iphone").status_code == 200
        assert c.get("/api/push").json()["endpoints"] == []
    with TestClient(api.app) as anon:
        assert anon.put("/api/push/settings", json={}).status_code in (401, 403)


async def test_plugin_post_notifies_but_ephemeral_progress_does_not(db, sent):
    import core.web.api as api
    from conftest import register_channel
    register_channel("rc-a", "remote-control:a")
    push.add_endpoint("iphone", URL)
    push.set_channel("remote-control:a", True)
    await api._handle_plugin_post("rc-a", {"channel": "remote-control:a", "role": "bot",
                                           "text": "thinking", "ephemeral": True, "parent_id": "t1"})
    await api._handle_plugin_post("rc-a", {"channel": "remote-control:a", "role": "user", "text": "vom handy"})
    assert sent == []
    await api._handle_plugin_post("rc-a", {"channel": "remote-control:a", "role": "bot",
                                           "text": "fertig", "parent_id": "t1"})
    assert len(sent) == 1


def test_send_test_reports_per_device(db, sent):
    assert push.send_test() == []
    push.add_endpoint("a", URL, "iPhone")
    push.add_endpoint("b", "https://push.sijba.eu/p/zzz", "iPad")
    r = push.send_test()
    assert [(x["id"], x["ok"]) for x in r] == [("a", True), ("b", True)]
    assert sent[0][1]["title"] == "SIJBA · Test"
    sent.codes["code"] = 410
    r = push.send_test()
    assert not any(x["ok"] for x in r) and "gone" in r[0]["detail"]
    assert push.endpoints() == {}


def test_send_test_survives_network_errors(db, monkeypatch):
    def boom(url, payload):
        raise OSError("down")
    monkeypatch.setattr(push, "_post", boom)
    push.add_endpoint("a", URL)
    r = push.send_test()
    assert r[0]["ok"] is False and "not reachable" in r[0]["detail"]
    assert "a" in push.endpoints()  # a network error must not delete the endpoint


def test_http_test_route(tmp_path, db, sent):
    api.configure(auth_token="tok", webhook_token="hook", config_dir=tmp_path, upload_dir=tmp_path)
    push.add_endpoint("iphone", URL, "iPhone")
    with TestClient(api.app) as c:
        c.headers.update({"Authorization": "Bearer tok"})
        res = c.post("/api/push/test").json()["results"]
        assert res == [{"id": "iphone", "name": "iPhone", "ok": True, "detail": "sent"}]


def test_preview_cleans_markdown_and_cuts_at_a_word():
    assert push.preview("**Fertig**: `ls` lief.\n\n- eins\n- zwei") == "Fertig: ls lief. eins zwei"
    assert push.preview("vorher ```py\nprint(1)\n``` nachher") == "vorher [code] nachher"
    assert push.preview("siehe [die Doku](https://x.example/a) bitte") == "siehe die Doku bitte"
    long = "wort " * 100
    out = push.preview(long, limit=22)
    assert out == "wort wort wort wort…" and len(out) <= 23
    assert push.preview("") == ""
