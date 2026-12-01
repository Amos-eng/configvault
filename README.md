# ConfigVault

**Versioned configuration, feature flags and deterministic rollouts. Pure Python, with an immutable audit trail.**

ConfigVault stores feature flags and configs as **immutable versions** (`v1`, `v2`, ...), evaluates them per environment, user and tenant using **deterministic SHA-256 bucketing**, supports **rollbacks that never delete history**, and reports on every change and evaluation with **pandas** analytics.

![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688)
![SQLite](https://img.shields.io/badge/SQLite-WAL-003B57)
![Tests](https://img.shields.io/badge/tests-45%20passing-brightgreen)

> Part of a five-project pure-Python engineering lineup: **MacroPulse API** (live FX APIs and risk analytics) · **LedgerGuard** (double-entry ledger and reconciliation) · **PriceRadar** (conditional polling and anomaly alerts) · **DocuGraph** (SQLite FTS5 + TF-IDF hybrid search) · **ConfigVault** (versioned rollouts and audit diffs).

---

## Features

| | |
|---|---|
| **Deterministic rollouts** | `sha256(flag:salt:user)` maps each user to one of 10,000 buckets. The same user always gets the same answer, on every server, with 0.01% precision. |
| **Monotonic ramps** | Anyone included at 10% stays included at 30%. Ramping up never flips existing users off. |
| **Targeting** | Per-environment (`dev`/`staging`/`prod`) user and tenant allow/block lists, plus ordered context rules (`eq`, `in`, `gt`, `contains`, `starts_with`, ...) with optional per-rule rollouts. |
| **Immutable versions** | Every change is a new row. SQLite triggers reject `UPDATE`/`DELETE` on history, even from raw SQL. |
| **Structured diffs** | Each version records field-level changes such as `environments.prod.rollout_percentage: 10 → 50`. |
| **Safe rollbacks** | Rolling back to `v1` creates a *new* version (`v4`, `action=rollback`), so nothing is lost. |
| **Concurrency control** | `expected_version` gives optimistic locking, and a stale write returns `409`. SHA-256 checksums reject updates that change nothing. |
| **Audit analytics** | pandas summaries: changes by actor and action, rollbacks per config, most-changed fields, evaluation reasons and live on-rates. |

## Architecture

```mermaid
flowchart LR
    C["Client / SDK"] -->|REST| API["main.py - FastAPI"]
    API --> EV["evaluator.py - rules and SHA-256 buckets"]
    API --> VS["versions.py - versions, diffs, rollback, pandas"]
    VS --> DB[("db.py - SQLite WAL with immutable triggers")]
    EV -.->|reads current version| VS
```

| Module | Responsibility |
|---|---|
| `configvault/evaluator.py` | Pydantic v2 flag models and the pure, deterministic evaluation engine (no I/O) |
| `configvault/db.py` | Async SQLAlchemy engine, ORM tables, WAL pragmas, immutability triggers |
| `configvault/versions.py` | `VersionStore`: create/update/rollback, history, diffs, evaluation log, pandas analytics |
| `configvault/main.py` | FastAPI app factory, endpoints, error → HTTP status mapping |

### Evaluation order

For a flag in the requested environment, the first matching step wins:

1. Environment not configured → `default` (`ENV_NOT_CONFIGURED`)
2. Environment disabled → `default` (`DISABLED`)
3. User or tenant on a **block list** → `default` (`BLOCKLIST`)
4. User or tenant on an **allow list** → on-value (`ALLOWLIST`)
5. First **matching rule** (all conditions true, and inside the rule's rollout if it has one) → rule value (`RULE_MATCH`)
6. Inside the environment's **rollout %** → on-value (`ROLLOUT`)
7. Otherwise → `default` (`DEFAULT`)

## Quick start

```bash
git clone https://github.com/Amos-eng/configvault.git
cd configvault
python -m venv .venv
source .venv/Scripts/activate      # Windows Git Bash  (macOS/Linux: source .venv/bin/activate)
pip install -e ".[dev]"

pytest -v                          # 45 tests
bash scripts/demo.sh               # end-to-end walkthrough
uvicorn configvault.main:app --reload   # then open http://127.0.0.1:8000/docs
```

The database defaults to `./configvault.db`. Override it with `CONFIGVAULT_DB_URL`, for example `sqlite+aiosqlite:///./other.db`.

## API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/configs` | Create a config (`v1`) |
| `GET` | `/configs/{key}` | Current version |
| `PUT` | `/configs/{key}` | New version, with optional `expected_version` |
| `POST` | `/configs/{key}/rollback` | Non-destructive rollback to `target_version` |
| `GET` | `/configs/{key}/history` | All versions, each with its diff |
| `GET` | `/configs/{key}/versions/{n}` | A specific version |
| `GET` | `/configs/{key}/diff?from=1&to=3` | Diff between any two versions |
| `POST` | `/evaluate` | Evaluate up to 100 flags for one context |
| `GET` | `/audit/summary?since=...` | pandas audit and evaluation analytics |
| `GET` | `/health` | Liveness check |

**Errors** come back as `{"error": "<Type>", "detail": "..."}`: `404` not found · `409` duplicate key, stale `expected_version` or no-op update · `422` validation error or path/body key mismatch.

### Example

```bash
# Create
curl -X POST localhost:8000/configs -H "Content-Type: application/json" -d '{
  "actor": "amos", "comment": "initial rollout",
  "config": {
    "key": "new_checkout", "default": false,
    "environments": {
      "prod": {
        "rollout_percentage": 25,
        "allow_users": ["vip-1"],
        "rules": [{"id": "ke-pro", "value": true,
                   "conditions": [{"attribute": "country", "operator": "eq", "value": "KE"},
                                  {"attribute": "plan", "operator": "in", "value": ["pro", "team"]}]}]
      }
    }
  }
}'

# Evaluate
curl -X POST localhost:8000/evaluate -H "Content-Type: application/json" -d '{
  "environment": "prod", "user_id": "user-42",
  "attributes": {"country": "KE", "plan": "pro"},
  "keys": ["new_checkout"]
}'
# → {"results":[{"key":"new_checkout","value":true,"reason":"RULE_MATCH",
#                "rule_id":"ke-pro","bucket":4902,"version":1,...}],"missing":[]}

# Roll back
curl -X POST localhost:8000/configs/new_checkout/rollback -H "Content-Type: application/json" \
  -d '{"actor": "oncall", "target_version": 1, "comment": "errors spiking"}'
```

### Demo output (`bash scripts/demo.sh`)

```
== 2. Ramp prod to 50% (optimistic concurrency: expected_version=1) ==
v2
  changed  environments.prod.rollout_percentage: 10.0 -> 50.0

== 3. A stale write is rejected (expected_version=1 again) ==
  HTTP 409 (conflict)

== 4. Evaluate for a few users (deterministic SHA-256 buckets) ==
  user-42: value=True  reason=ROLLOUT    bucket=4902
  user-7: value=False reason=DEFAULT    bucket=8802
  vip-1: value=True  reason=ALLOWLIST  bucket=None

== 5. Simulate 1,000 users and measure the real rollout rate ==
  506 / 1000 users got the feature (target 50%)

== 7. Full history ==
  v1  create   by amos    initial rollout
  v2  update   by amos    ramp to 50%
  v3  rollback by oncall  checkout errors spiking
```

## Testing

```bash
pytest -v
```

The 45 tests cover:

- **Determinism:** identical results across repeated evaluations, a known bucket value, ±1.5% distribution accuracy over 20k users, monotonic ramps, and tenant-level bucketing that keeps a tenant together.
- **Targeting:** block beats allow, rule order, per-rule rollouts, every operator, type-mismatch safety, missing attributes.
- **Versioning:** WAL mode active, immutability enforced at the database level, structured diffs, no-op rejection, optimistic concurrency.
- **Rollbacks:** non-destructive, history preserved, evaluation switches to the rolled-back config.
- **API:** status codes, validation, batch evaluation with missing keys, audit summary with `since` filtering.

## Design decisions

- **SHA-256 over `hash()`**: Python's built-in `hash()` is randomized per process, so buckets would differ between servers. SHA-256 is stable everywhere.
- **Buckets compared with `<`**: `bucket < pct × 100` makes ramps monotonic for free.
- **Salt per flag**: changing `salt` reshuffles a flag's population without renaming it, and different flags never share the same "lucky" users.
- **Append-only history plus triggers**: immutability is enforced by the database, not by convention, so audit diffs can always be trusted.
- **Evaluator has no I/O**: `evaluate()` is a pure function, easy to test and cheap to embed in an SDK.

## Project layout

```
configvault/
├── configvault/
│   ├── __init__.py
│   ├── evaluator.py      # rules + deterministic bucketing
│   ├── db.py             # async SQLAlchemy, SQLite WAL, triggers
│   ├── versions.py       # versions, diffs, rollbacks, pandas analytics
│   └── main.py           # FastAPI app
├── scripts/
│   └── demo.sh           # end-to-end walkthrough
├── tests/
│   └── test_configvault.py
└── pyproject.toml
```
