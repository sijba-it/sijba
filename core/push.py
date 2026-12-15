"""Push notifications for finished replies, delivered through a klopf relay.

The app registers with the relay (App Attest) and hands Core only an *opaque endpoint URL*; Core
never sees a device token. Which channels notify is a per-channel switch the user sets in the app.
State lives in the context store, namespace `push`:

  endpoints  {device_id: {"url": ..., "name": ...}}
  channels   {channel_or_source: true|false}
  settings   {"include_text": false}    # default: generic text, no message content leaves Core

Only relay hosts from PUSH_RELAY_HOSTS (default push.sijba.eu) are accepted, https only, no
redirects: an endpoint URL is user input and Core makes the request.
"""
from __future__ import annotations
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

import httpx

import core.log as log
import core.store as store

_logger = log.get("push")

NS = "push"
_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="push")
_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


def relay_hosts() -> set[str]:
    raw = os.environ.get("PUSH_RELAY_HOSTS", "push.sijba.eu")
    return {h.strip().lower() for h in raw.split(",") if h.strip()}


def valid_url(url: Any) -> bool:
    if not isinstance(url, str) or len(url) > 512:
        return False
    u = urlsplit(url)
    return (
        u.scheme == "https"
        and (u.hostname or "").lower() in relay_hosts()
        and not u.username and not u.password
        and u.path.startswith("/p/") and len(u.path) > 3
        and not u.query and not u.fragment
    )


def _get(key: str, default):
    v = store.get(NS, key)
    return default if v is None else v


def endpoints() -> Dict[str, dict]:
    return _get("endpoints", {})


def channels() -> Dict[str, bool]:
    return _get("channels", {})


def settings() -> dict:
    return {"include_text": False, **_get("settings", {})}


def add_endpoint(device_id: str, url: str, name: str = "") -> None:
    if not _ID_RE.match(device_id):
        raise ValueError("invalid device id")
    if not valid_url(url):
        raise ValueError("url must be https://<relay host>/p/<id> (see PUSH_RELAY_HOSTS)")
    eps = endpoints()
    eps[device_id] = {"url": url, "name": str(name)[:100]}
    store.set(NS, "endpoints", eps)


def remove_endpoint(device_id: str) -> None:
    eps = endpoints()
    if eps.pop(device_id, None) is not None:
        store.set(NS, "endpoints", eps)


def set_channel(key: str, enabled: bool) -> None:
    if not key or len(key) > 200:
        raise ValueError("invalid channel")
    ch = channels()
    if enabled:
        ch[key] = True
    else:
        ch.pop(key, None)
    store.set(NS, "channels", ch)


def set_settings(**kw) -> None:
    s = settings()
    if "include_text" in kw:
        s["include_text"] = bool(kw["include_text"])
    store.set(NS, "settings", s)


def _post(url: str, payload: dict) -> int:
    with httpx.Client(timeout=10, follow_redirects=False) as c:
        return c.post(url, json=payload).status_code


def _send_all(eps: Dict[str, dict], payload: dict) -> None:
    for device_id, ep in eps.items():
        url = ep.get("url")
        if not isinstance(url, str) or not valid_url(url):
            continue
        try:
            code = _post(url, payload)
        except Exception as exc:  # network trouble must never touch reply delivery
            _logger.warning(f"push to {device_id} failed: {exc}")
            continue
        if code == 410:  # relay: device is gone
            _logger.info(f"push endpoint {device_id} is gone, removing")
            remove_endpoint(device_id)
        elif code >= 300:
            _logger.warning(f"push to {device_id}: relay answered {code}")


_FENCE = re.compile(r"```.*?```", re.S)
_MD = re.compile(r"(\*\*|__|`|^#+\s*|^>\s*|^[-*]\s+)", re.M)


def preview(text: str, limit: int = 180) -> str:
    """Notification body from a reply: code blocks collapsed, markdown marks and line breaks
    removed, cut at a word boundary."""
    t = _FENCE.sub(" [code] ", text or "")
    t = _MD.sub("", t)
    t = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", t)  # [label](url) -> label
    t = " ".join(t.split())
    if len(t) <= limit:
        return t
    cut = t[:limit].rsplit(" ", 1)[0] or t[:limit]
    return cut.rstrip(" ,.;:-") + "…"


def notify_reply(*, channel: Optional[str], source: Optional[str], text: str) -> None:
    """Called for every final reply; sends only if the user switched this channel on."""
    try:
        on = channels()
        key = next((k for k in (channel, source) if k and on.get(k)), None)
        if not key:
            return
        eps = endpoints()
        if not eps:
            return
        body = preview(text) if settings()["include_text"] else "New reply"
        payload = {
            "title": f"SIJBA · {key}",
            "body": body or "New reply",
            # no collapse_id: a replacing notification is not shown by many smartwatches, so every reply is its own
            "data": {"channel": key},
        }
        _pool.submit(_send_all, eps, payload)
    except Exception as exc:
        _logger.warning(f"push notify failed: {exc}")


def send_test() -> list[dict]:
    """Send a test notification to every registered device and report what happened per device
    (used by the app's "Send test push" button). Blocking: call from a thread."""
    out = []
    payload = {"title": "SIJBA · Test", "body": "Test notification",
               "data": {"channel": "test"}}
    for device_id, ep in endpoints().items():
        row = {"id": device_id, "name": ep.get("name", ""), "ok": False, "detail": ""}
        out.append(row)
        url = ep.get("url")
        if not isinstance(url, str) or not valid_url(url):
            row["detail"] = "endpoint URL is not an allowed relay URL"
            continue
        try:
            code = _post(url, payload)
        except Exception as exc:
            row["detail"] = f"relay not reachable: {exc}"[:200]
            continue
        if code == 410:
            remove_endpoint(device_id)
            row["detail"] = "device is gone, endpoint removed - register again"
        elif code < 300:
            row["ok"], row["detail"] = True, "sent"
        else:
            row["detail"] = f"relay answered {code}"
    return out
