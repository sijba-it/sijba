# TODO 07 — Core in Rust? (idea + plan, nothing decided)

## Why think about it

Hosted tenants each run a Core pod (plus config tool and sidecars). Core is Python
(FastAPI, SQLite, httpx); an idle Python process of this kind is roughly **60-120 MB** RSS (estimate,
measure first), a comparable Rust service **10-25 MB**. The lever is *tenants per node*, not the
single pod: 150 MB -> 30 MB per tenant is ~5x as many tenants on the same hardware, which matters
for the hosted/paid tier.

Rust over Go because the Python runtime and libraries are what costs the memory; Go still brings a
GC runtime (~8-20 MB idle). (klopf is Go: a tiny, finished service where the difference does not pay.)

## Step 0 — measure before deciding

- `kubectl top pod` for a few real tenants on Hetzner (k3she1), and per container: where does the
  memory go - Core, config tool, plugins/sidecars? Often not Core.
- Idle after start, with ~10 connected plugins, and during a reply stream; watch for hours (Python
  rarely returns memory to the OS).
- If Core is a small share of the pod, cheaper wins first: slimmer images, drop unused imports,
  `MALLOC_ARENA_MAX`, one process instead of several.

## What a port has to cover

| Area | Today (Python) | Rust |
|---|---|---|
| HTTP + WebSocket API | FastAPI (`core/web/api.py`) | axum + tokio-tungstenite |
| Queues, transcript, store | SQLite (`core/db.py`, msg_queue, transcript, store) | rusqlite (bundled), same schema |
| Registry, pipeline, reply, push | `core/registry.py`, `pipeline.py`, `reply.py`, `push.py` | straight ports |
| Templates (regex-router inject) | Jinja2, `StrictUndefined` | **minijinja** (same author; strict undefined mode; `minijinja-contrib` pycompat for `.items()`/string methods) |
| Config / reload | YAML + Jinja | serde_yaml, same files |
| **Handlers** | Python files loaded at runtime (`handler_loader.py`) | **the hard part** (below) |

Templates are *not* the problem: the only Jinja use is `plugins-builtin/regex-router` and the docs
show plain `{{ text }}`, `{{ rest }}`, `{{ groups[0] }}`.

## The real design question: Python handlers

Core loads handler `.py` files from the config dir and calls them in-process. A Rust Core cannot.
Options:

1. **Handlers become processes** (they already can: remote handlers register over
   `/api/register` + `/invoke`, plugins over the WebSocket). Core only routes; built-in handlers
   move to the existing plugin protocol. Cleanest, memory is only paid when a handler is used.
2. Embed a scripting language (Rhai, Lua via mlua) - new language for users, not Python.
3. Embed Python (PyO3) - defeats the memory goal.

Recommendation: option 1; keep a Python "handler host" plugin for people with existing `.py`
handlers.

## Keep the wire protocol identical

The plugin WebSocket protocol, `/api/*` endpoints, envelope format and SQLite schema do not change.
Then:

- Plugins, the app, the config tool and klopf need **no changes**.
- A Rust Core is a drop-in per tenant (chart value `core.image`), so tenants can be moved one by one
  and rolled back.
- The existing pytest suite can run **black-box against the Rust binary** (start it, point
  `tests/` HTTP/WS clients at it) as the compatibility spec, instead of rewriting 250+ tests.

## Phases

0. Measure (above). Decide go / no-go with real numbers.
1. Spec: freeze the protocol from `docs/api.md`, `docs/architecture.md` and the tests; list gaps.
2. Skeleton: axum server, auth (`authhash`), SQLite schema, `/api/version`, `/api/handlers`,
   plugin WebSocket register/heartbeat.
3. Message path: inbound/outbound queues, retry/backoff (todo-02), pipeline, reply fan-out
   (`reply_chunk` + final reply with `parent_id`), transcript, uploads.
4. Routing: regex-router port or kept as a plugin; minijinja templates; `webhook:*` sources.
5. Push (`core/push.py` -> klopf calls), store API, admin/reload.
6. Shadow run: one tenant (yours, `rbartl.sijba.eu`) on the Rust Core for a few weeks; compare memory
   and behaviour; then new tenants default to Rust.

## Risks

- Wochen of work, and two Cores to maintain during the transition (features land twice) - mitigate by
  freezing the Python Core's feature set once phase 3 starts.
- Python handler users: need the handler-host plugin and a migration note.
- Subtle behaviour in queue/retry/streaming semantics: the black-box test run is the safety net.
- Rust compile times / CI image size: multi-stage build, distroless static (musl) image.

## Not in scope

Rewriting plugins, the app or the config tool. They talk to Core over the protocol and stay as they are.
