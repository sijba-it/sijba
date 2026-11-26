"""Invoke a single handler against an envelope. Returns plugin response dict."""
from __future__ import annotations
import asyncio
import json
import os
import re
from pathlib import Path
from typing import Any, Dict

import httpx

import core.log as log
import core.state as state
from core.envelope import Envelope

_logger = log.get("plugin_runner")

# Absolute path to the plugins-builtin directory that ships with core.
# Use {sijba_plugins} in handler exec fields to reference it portably.
BUILTIN_DIR = Path(__file__).parent.parent / "plugins-builtin"


# Hosted installs set SIJBA_ALLOW_EXEC=0: handlers may then only run the bundled plugins below
# (not core.yaml, so tenants cannot switch it back on). Self-hosted installs keep the default.
EXEC_ALLOWED_PLUGINS = ("regex-router", "llm-router", "llm")
# Never handed to handler subprocesses, whatever the handler's env block says.
_SECRET_ENV = ("SIJBA_AUTH_TOKEN", "SIJBA_SERVICE_TOKEN", "SIJBA_WEBHOOK_TOKEN")


def exec_unrestricted() -> bool:
    return os.environ.get("SIJBA_ALLOW_EXEC", "1").strip().lower() not in ("0", "false", "no", "off")


def exec_allowed(handler: dict, config_dir: Path) -> bool:
    """May this exec_json handler run? Always on self-hosted installs; on restricted ones
    only `{sijba_plugins}/<allowed plugin>/main.py` (path normalised, so `..` cannot escape)."""
    if exec_unrestricted():
        return True
    resolved = Path(os.path.normpath(_resolve_exec(str(handler.get("exec", "")), config_dir)))
    return (resolved.name == "main.py" and resolved.parent.parent == BUILTIN_DIR
            and resolved.parent.name in EXEC_ALLOWED_PLUGINS)


def _expand(value: str, env: dict) -> str:
    """`${VAR}` / `$VAR` from `env` (unknown names stay as they are, like os.path.expandvars)."""
    return re.sub(r"\$(?:\{(\w+)\}|(\w+))",
                  lambda m: env.get(m.group(1) or m.group(2), m.group(0)), value)


def resolve_env(handler: dict) -> dict:
    """Build the environment for a subprocess: inherit the server's environment minus its own
    secrets, merge the handler ``env`` block and expand ``${VAR}`` references (also without
    those secrets, so a handler cannot read them through the expansion)."""
    merged = {k: v for k, v in os.environ.items() if k not in _SECRET_ENV}
    for key, val in (handler.get("env") or {}).items():
        merged[key] = _expand(val, merged)
    return merged


def _resolve_exec(exec_path: str, config_dir: Path) -> str:
    exec_path = exec_path.replace("{sijba_plugins}", str(BUILTIN_DIR))
    if exec_path.startswith("."):
        return str((config_dir / exec_path).resolve())
    return exec_path


def _context_key(handler: dict, envelope: Envelope) -> tuple[str, str] | None:
    """Return (namespace, key) if this handler uses context, else None."""
    ctx_cfg = handler.get("context")
    if not ctx_cfg:
        return None
    namespace = ctx_cfg.get("namespace") or handler["id"]
    key_field = ctx_cfg.get("key", "chat_id")
    key = (envelope.get("source_meta") or {}).get(key_field) or envelope.get("source", "default")
    return namespace, str(key)


async def invoke(handler: Dict[str, Any], envelope: Envelope, config_dir: Path) -> dict:
    """Invoke handler, return response. Never raises."""
    import core.store as store

    # Enrich envelope with context if handler requests it
    ctx_loc = _context_key(handler, envelope)
    if ctx_loc:
        namespace, key = ctx_loc
        ctx_data = store.get(namespace, key) or {}
        envelope = {**envelope, "context": ctx_data}

    # Enrich envelope with everything a router can route to: file/remote
    # handlers *and* live plugin channels. Without the channels a router is
    # blind to Cursor/Claude and can only ever answer "no route".
    if handler.get("receive_handler_context"):
        import core.registry as registry

        summaries = [
            {"id": h["id"], "router_hint": h["router_hint"]}
            for h in state.handlers
            if h.get("router_hint") and h["id"] != handler["id"]
        ]
        summaries += registry.channel_routing_targets()
        envelope = {**envelope, "handlers": summaries}

    response = await _invoke_per_message(handler, envelope, config_dir)

    # Save context_update if returned
    if ctx_loc and "context_update" in response:
        namespace, key = ctx_loc
        store.set(namespace, key, response.pop("context_update"))

    return response


async def _invoke_per_message(handler: Dict[str, Any], envelope: Envelope, config_dir: Path) -> dict:
    htype = handler.get("type", "exec_json")
    if htype == "exec_json":
        return await _exec_json(handler, envelope, config_dir)
    if htype == "http":
        return await _http_once(handler, envelope)
    _logger.error(f"Unknown handler type '{htype}'")
    return {"continue": True, "_error": f"unknown handler type '{htype}'"}


async def _exec_json(handler: dict, envelope: Envelope, config_dir: Path) -> dict:
    """Spawn the plugin, hand it the envelope as JSON on stdin, read a JSON
    response back from stdout."""
    if not exec_allowed(handler, config_dir):
        _logger.error(f"exec handler '{handler.get('id')}' refused: exec handlers are restricted on this install")
        return {"continue": True, "_error": "exec handlers are disabled on this install"}
    exec_path = _resolve_exec(handler.get("exec", ""), config_dir)
    timeout = handler.get("timeout_seconds", 10)
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            exec_path, *handler.get("args", []),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=resolve_env(handler),
        )
        stdout, stderr = await asyncio.wait_for(
            proc.communicate(json.dumps(envelope).encode()), timeout=timeout
        )
    except asyncio.TimeoutError:
        _logger.error(f"[{handler['id']}] exec_json timed out after {timeout}s")
        if proc is not None:
            try:
                proc.kill()
            except Exception:
                pass
        return {"continue": True, "_error": f"timed out after {timeout}s"}
    except Exception as exc:
        _logger.error(f"[{handler['id']}] exec_json error: {exc}")
        return {"continue": True, "_error": str(exc)}

    if stderr:
        _logger.debug(f"[{handler['id']}] stderr: {stderr.decode().rstrip()}")

    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        _logger.error(f"[{handler['id']}] exec_json invalid JSON output: {stdout!r}")
        return {"continue": True, "_error": "invalid JSON output"}


async def _http_once(handler: dict, envelope: Envelope) -> dict:
    """POST the envelope to a remote handler (see registry.register).

    A failure comes back as `_error` rather than an exception: the pipeline
    keeps running, but an *outbound* message whose only handler failed this
    way must not be counted as delivered (pipeline.process_outbound)."""
    startup = handler.get("startup") or {}
    url = startup.get("url", "").rstrip("/") + startup.get("invoke_path", "/invoke")
    try:
        async with httpx.AsyncClient() as client:
            r = await client.post(
                url, json=envelope, timeout=handler.get("timeout_seconds", 10)
            )
            return r.json()
    except Exception as exc:
        _logger.error(f"[{handler['id']}] http invoke error: {exc}")
        return {"continue": True, "_error": str(exc)}
