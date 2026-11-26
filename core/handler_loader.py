"""Load, validate, and sort handler configs from the config directory."""
from __future__ import annotations
import json
import re
from pathlib import Path
from typing import Any, Dict, List

import jsonschema

import core.log as log
import core.plugin_runner as plugin_runner

_logger = log.get("handler_loader")
_SCHEMA_PATH = Path(__file__).parent.parent / "schema" / "handler.schema.json"
_schema: dict = {}

DEFAULTS: Dict[str, Any] = {
    "priority": 50.0,
    "category": [],
    "required": False,
    "await_response": True,
    "allow_direct_inject": False,
    "continue_on_match": True,
    "args": [],
    "timeout_seconds": 10,
}


def _get_schema() -> dict:
    global _schema
    if not _schema:
        with open(_SCHEMA_PATH) as fh:
            _schema = json.load(fh)
    return _schema


def _priority_from_filename(stem: str) -> float | None:
    m = re.match(r"^(\d+(?:\.\d+)?)", stem)
    return float(m.group(1)) if m else None


def load(config_dir: Path, errors: List[str] | None = None) -> List[Dict[str, Any]]:
    schema = _get_schema()
    handlers_dir = config_dir / "handlers"
    if not handlers_dir.exists():
        _logger.warning(f"handlers/ not found in {config_dir}")
        return []

    loaded: List[Dict[str, Any]] = []
    for path in sorted(handlers_dir.glob("*.json")):
        try:
            with open(path) as fh:
                handler: Dict[str, Any] = json.load(fh)
        except json.JSONDecodeError as exc:
            _logger.error(f"JSON parse error in {path.name}: {exc}")
            if errors is not None:
                errors.append(f"{path.name}: {exc}")
            continue

        if handler.get("lifecycle") == "persistent":
            msg = f"{path.name}: lifecycle 'persistent' (NDJSON) is no longer supported — use a connector (/api/register) or plugin WebSocket"
            _logger.error(msg)
            if errors is not None:
                errors.append(msg)
            continue
        if handler.get("direction") == "source":
            msg = f"{path.name}: direction 'source' is no longer supported — use a connector or /api/message"
            _logger.error(msg)
            if errors is not None:
                errors.append(msg)
            continue
        if handler.get("shared_process"):
            msg = f"{path.name}: shared_process is no longer supported"
            _logger.error(msg)
            if errors is not None:
                errors.append(msg)
            continue

        # Drop legacy keys so older configs with lifecycle: per_message still load.
        handler.pop("lifecycle", None)
        handler.pop("shared_process", None)
        if isinstance(handler.get("startup"), dict):
            handler["startup"].pop("restart_policy", None)
            if not handler["startup"]:
                handler.pop("startup", None)

        # Derive priority from filename if not explicit
        if "priority" not in handler:
            fp = _priority_from_filename(path.stem)
            if fp is not None:
                handler["priority"] = fp

        # Apply defaults
        for key, val in DEFAULTS.items():
            handler.setdefault(key, val)

        # Validate against schema
        try:
            jsonschema.validate(handler, schema)
        except jsonschema.ValidationError as exc:
            _logger.error(f"Handler {path.name} validation error: {exc.message}")
            if errors is not None:
                errors.append(f"{path.name}: {exc.message}")
            continue

        if handler.get("type", "exec_json") == "exec_json" and not plugin_runner.exec_allowed(handler, config_dir):
            msg = (f"{path.name}: exec handlers are restricted on this install "
                   f"(only bundled plugins: {', '.join(plugin_runner.EXEC_ALLOWED_PLUGINS)})")
            _logger.error(msg)
            if errors is not None:
                errors.append(msg)
            continue

        loaded.append(handler)
        _logger.info(f"Loaded handler '{handler['id']}' (priority={handler['priority']})")

    loaded.sort(key=lambda h: h["priority"])
    return loaded
