"""ConfigVault test suite. Phase 1: evaluator. Phase 2: versions. Phase 3: API."""

from __future__ import annotations

import sqlite3

import httpx
import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy import text

from configvault.db import init_db, make_engine, make_sessionmaker
from configvault.evaluator import (
    Condition,
    Environment,
    EnvironmentConfig,
    EvaluationContext,
    FlagDefinition,
    Operator,
    Reason,
    Rule,
    compute_bucket,
    evaluate,
    in_rollout,
)
from configvault.main import create_app
from configvault.versions import (
    ConfigExistsError,
    ConfigNotFoundError,
    KeyMismatchError,
    NoChangeError,
    VersionConflictError,
    VersionNotFoundError,
    VersionStore,
    diff,
)


def ctx(env: str = "prod", user: str | None = "u-1", tenant: str | None = None, **attrs):
    return EvaluationContext(environment=env, user_id=user, tenant_id=tenant, attributes=attrs)


def flag(**env_cfg) -> FlagDefinition:
    return FlagDefinition(
        key="new_checkout",
        default=False,
        environments={Environment.PROD: EnvironmentConfig(**env_cfg)},
    )


# --------------------------- deterministic bucketing --------------------------
def test_bucket_is_deterministic_and_known():
    b = compute_bucket("new_checkout", "user-42")
    assert b == compute_bucket("new_checkout", "user-42")
    assert 0 <= b < 10_000


def test_bucket_changes_with_flag_key_and_salt():
    ids = [f"user-{i}" for i in range(200)]
    a = [compute_bucket("flag_a", u) for u in ids]
    b = [compute_bucket("flag_b", u) for u in ids]
    c = [compute_bucket("flag_a", u, salt="v2") for u in ids]
    assert a != b and a != c


def test_rollout_consistency_across_repeated_evaluations():
    f = flag(rollout_percentage=37)
    for i in range(500):
        c = ctx(user=f"user-{i}")
        first = evaluate(f, c)
        assert all(evaluate(f, c) == first for _ in range(3))


def test_rollout_distribution_is_close_to_target():
    f = flag(rollout_percentage=25)
    n = 20_000
    on = sum(evaluate(f, ctx(user=f"user-{i}")).value is True for i in range(n))
    assert abs(on / n - 0.25) < 0.015


def test_rollout_is_monotonic_when_percentage_increases():
    users = [f"user-{i}" for i in range(2_000)]
    at_10 = {u for u in users if evaluate(flag(rollout_percentage=10), ctx(user=u)).value}
    at_30 = {u for u in users if evaluate(flag(rollout_percentage=30), ctx(user=u)).value}
    assert at_10 <= at_30


@pytest.mark.parametrize("pct,expected", [(0, False), (100, True)])
def test_rollout_edges(pct, expected):
    assert all(
        evaluate(flag(rollout_percentage=pct), ctx(user=f"u{i}")).value is expected
        for i in range(300)
    )
    assert in_rollout(9_999, 100) and not in_rollout(0, 0)


def test_tenant_bucketing_keeps_a_tenant_together():
    f = flag(rollout_percentage=50, bucket_by="tenant_id")
    for t in range(50):
        values = {evaluate(f, ctx(user=f"u{i}", tenant=f"t{t}")).value for i in range(20)}
        assert len(values) == 1


# ------------------------------ lists & fallbacks -----------------------------
def test_block_list_beats_allow_list():
    f = flag(allow_users=["u-1"], block_users=["u-1"], rollout_percentage=100)
    r = evaluate(f, ctx(user="u-1"))
    assert (r.value, r.reason) == (False, Reason.BLOCKLIST)


def test_allow_list_beats_zero_rollout_and_tenant_lists():
    assert evaluate(flag(allow_users=["u-1"]), ctx()).reason == Reason.ALLOWLIST
    r = evaluate(flag(allow_tenants=["acme"]), ctx(user="x", tenant="acme"))
    assert (r.value, r.reason) == (True, Reason.ALLOWLIST)
    r = evaluate(flag(block_tenants=["acme"], rollout_percentage=100), ctx(tenant="acme"))
    assert r.reason == Reason.BLOCKLIST


def test_missing_and_disabled_environment_fall_back_to_default():
    f = flag(rollout_percentage=100)
    assert evaluate(f, ctx(env="dev")).reason == Reason.ENV_NOT_CONFIGURED
    off = flag(enabled=False, rollout_percentage=100)
    r = evaluate(off, ctx())
    assert (r.value, r.reason) == (False, Reason.DISABLED)


def test_anonymous_users_only_get_full_rollout():
    assert evaluate(flag(rollout_percentage=99), ctx(user=None)).reason == Reason.DEFAULT
    assert evaluate(flag(rollout_percentage=100), ctx(user=None)).reason == Reason.ROLLOUT


# ---------------------------------- rules -------------------------------------
def test_first_matching_rule_wins_and_serves_its_value():
    f = flag(
        value="v-default-on",
        rules=[
            Rule(id="beta-ke", value="beta",
                 conditions=[Condition(attribute="country", operator="eq", value="KE"),
                             Condition(attribute="plan", operator="in", value=["pro", "team"])]),
            Rule(id="all-ke", value="ke",
                 conditions=[Condition(attribute="country", operator="eq", value="KE")]),
        ],
    )
    assert evaluate(f, ctx(country="KE", plan="pro")).rule_id == "beta-ke"
    r = evaluate(f, ctx(country="KE", plan="free"))
    assert (r.value, r.rule_id) == ("ke", "all-ke")
    assert evaluate(f, ctx(country="US")).reason == Reason.DEFAULT


def test_rule_level_rollout_falls_through_when_outside_bucket():
    f = flag(rules=[Rule(id="half", value="x", rollout_percentage=50,
                         conditions=[Condition(attribute="plan", operator="eq", value="pro")])])
    reasons = {evaluate(f, ctx(user=f"u{i}", plan="pro")).reason for i in range(300)}
    assert reasons == {Reason.RULE_MATCH, Reason.DEFAULT}


@pytest.mark.parametrize(
    "op,expected,attr,match",
    [
        ("neq", "free", "pro", True), ("gt", 10, 11, True), ("gte", 10, 10, True),
        ("lt", 10, 10, False), ("lte", 10, 10, True), ("not_in", ["a"], "b", True),
        ("contains", "beta", "beta-testers", True), ("starts_with", "2.", "2.4.1", True),
        ("gt", 5, "abc", False),  # type mismatch never matches
    ],
)
def test_operators(op, expected, attr, match):
    rule = Rule(id="r", value=1, conditions=[Condition(attribute="a", operator=op, value=expected)])
    assert (evaluate(flag(rules=[rule]), ctx(a=attr)).reason == Reason.RULE_MATCH) is match


def test_missing_attribute_only_satisfies_negative_operators():
    neg = Rule(id="n", value=1, conditions=[Condition(attribute="x", operator="neq", value=1)])
    pos = Rule(id="p", value=1, conditions=[Condition(attribute="x", operator="eq", value=1)])
    assert evaluate(flag(rules=[neg]), ctx()).reason == Reason.RULE_MATCH
    assert evaluate(flag(rules=[pos]), ctx()).reason == Reason.DEFAULT


def test_validation_rejects_bad_input():
    with pytest.raises(ValidationError):
        Condition(attribute="a", operator=Operator.IN, value="not-a-list")
    with pytest.raises(ValidationError):
        EnvironmentConfig(rollout_percentage=150)
    with pytest.raises(ValidationError):
        FlagDefinition(key="bad key!")
    with pytest.raises(ValidationError):
        EvaluationContext(environment="qa")


# =========================================================================== #
# Phase 2: versions, diffs, rollbacks, audit analytics
# =========================================================================== #
@pytest_asyncio.fixture
async def store(tmp_path):
    engine = make_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
    await init_db(engine)
    yield VersionStore(make_sessionmaker(engine))
    await engine.dispose()


def make_flag(pct: float = 10, key: str = "new_checkout", **extra) -> FlagDefinition:
    return FlagDefinition(
        key=key,
        default=False,
        environments={"prod": EnvironmentConfig(rollout_percentage=pct, **extra)},
    )


async def test_sqlite_runs_in_wal_mode(store):
    async with store._sm() as s:
        assert (await s.execute(text("PRAGMA journal_mode"))).scalar() == "wal"


async def test_create_starts_at_v1_and_rejects_duplicates(store):
    v1 = await store.create(make_flag(), actor="alice", comment="initial")
    assert (v1.version, v1.label, v1.action, v1.actor) == (1, "v1", "create", "alice")
    assert len(v1.checksum) == 64
    with pytest.raises(ConfigExistsError):
        await store.create(make_flag(), actor="bob")


async def test_update_appends_version_with_structured_diff(store):
    await store.create(make_flag(10), actor="alice")
    v2 = await store.update("new_checkout", make_flag(25, allow_users=["vip"]), actor="bob")
    assert v2.version == 2
    changes = {c.path: c for c in v2.changes}
    assert changes["environments.prod.rollout_percentage"].old == 10
    assert changes["environments.prod.rollout_percentage"].new == 25
    assert changes["environments.prod.allow_users"].new == ["vip"]
    assert all(c.op == "changed" for c in v2.changes)


async def test_old_versions_are_immutable(store, tmp_path):
    await store.create(make_flag(10), actor="alice")
    await store.update("new_checkout", make_flag(50), actor="bob")
    v1 = await store.get_version("new_checkout", 1)
    assert v1.config.environments["prod"].rollout_percentage == 10

    conn = sqlite3.connect(tmp_path / "test.db")
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        conn.execute("UPDATE config_versions SET actor='mallory' WHERE version=1")
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        conn.execute("DELETE FROM config_versions")
    conn.close()


async def test_noop_update_and_key_mismatch_are_rejected(store):
    await store.create(make_flag(10), actor="alice")
    with pytest.raises(NoChangeError):
        await store.update("new_checkout", make_flag(10), actor="bob")
    with pytest.raises(KeyMismatchError):
        await store.update("new_checkout", make_flag(10, key="other"), actor="bob")
    with pytest.raises(ConfigNotFoundError):
        await store.update("missing", make_flag(10, key="missing"), actor="bob")


async def test_optimistic_concurrency_with_expected_version(store):
    await store.create(make_flag(10), actor="alice")
    await store.update("new_checkout", make_flag(20), actor="bob", expected_version=1)
    with pytest.raises(VersionConflictError):
        await store.update("new_checkout", make_flag(30), actor="carol", expected_version=1)


async def test_rollback_is_non_destructive(store):
    await store.create(make_flag(10), actor="alice")
    await store.update("new_checkout", make_flag(50), actor="bob")
    await store.update("new_checkout", make_flag(100), actor="bob")

    v4 = await store.rollback("new_checkout", 1, actor="oncall")
    assert (v4.version, v4.action, v4.rolled_back_to) == (4, "rollback", 1)
    assert v4.comment == "rollback to v1"
    assert v4.config == (await store.get_version("new_checkout", 1)).config
    assert v4.changes[0].old == 100 and v4.changes[0].new == 10

    history = await store.history("new_checkout")
    assert [h.label for h in history] == ["v1", "v2", "v3", "v4"]
    assert (await store.get_current("new_checkout")).version == 4


async def test_rollback_errors(store):
    await store.create(make_flag(10), actor="alice")
    with pytest.raises(NoChangeError):  # v1 is already current
        await store.rollback("new_checkout", 1, actor="oncall")
    with pytest.raises(VersionNotFoundError):
        await store.rollback("new_checkout", 9, actor="oncall")


async def test_compare_arbitrary_versions(store):
    await store.create(make_flag(10), actor="a")
    await store.update("new_checkout", make_flag(20), actor="a")
    await store.update("new_checkout", make_flag(20, block_users=["x"]), actor="a")
    paths = {c.path for c in await store.compare("new_checkout", 1, 3)}
    assert paths == {"environments.prod.rollout_percentage", "environments.prod.block_users"}


def test_diff_handles_added_removed_and_nested():
    old = {"a": 1, "b": {"c": 2, "d": 3}}
    new = {"a": 1, "b": {"c": 5}, "e": [1]}
    got = {(c.path, c.op) for c in diff(old, new)}
    assert got == {("b.c", "changed"), ("b.d", "removed"), ("e", "added")}
    assert diff(old, old) == []


async def test_audit_summary_aggregates_versions_and_evaluations(store):
    await store.create(make_flag(10), actor="alice")
    await store.update("new_checkout", make_flag(50), actor="bob")
    await store.rollback("new_checkout", 1, actor="oncall")
    await store.create(make_flag(5, key="dark_mode"), actor="alice")

    f = (await store.get_current("new_checkout")).config
    for i in range(200):
        c = ctx(user=f"user-{i}")
        await store.log_evaluation(evaluate(f, c), 3, c.user_id, None)

    s = await store.audit_summary()
    v = s["versions"]
    assert (v["total_versions"], v["total_configs"]) == (4, 2)
    assert v["by_action"] == {"create": 2, "update": 1, "rollback": 1}
    assert v["by_actor"]["alice"] == 2
    top = {row["key"]: row for row in v["per_config"]}
    assert top["new_checkout"]["rollbacks"] == 1 and top["new_checkout"]["latest_version"] == 3
    assert v["top_changed_fields"][0] == {
        "path": "environments.prod.rollout_percentage", "count": 2
    }

    e = s["evaluations"]
    assert e["total"] == 200
    assert set(e["by_reason"]) <= {"ROLLOUT", "DEFAULT"}
    assert 0.03 < e["per_flag"][0]["on_rate"] < 0.2  # ~10% rollout


async def test_audit_summary_empty_store(store):
    s = await store.audit_summary()
    assert s["versions"]["total_versions"] == 0 and s["evaluations"]["total"] == 0


# =========================================================================== #
# Phase 3: REST API
# =========================================================================== #
@pytest_asyncio.fixture
async def client(tmp_path):
    app = create_app(f"sqlite+aiosqlite:///{tmp_path / 'api.db'}")
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


def flag_body(pct: float = 10, key: str = "new_checkout", **extra) -> dict:
    return {
        "key": key,
        "default": False,
        "environments": {"prod": {"rollout_percentage": pct, **extra}},
    }


async def test_api_health(client):
    assert (await client.get("/health")).json() == {"status": "ok"}


async def test_api_create_get_and_duplicate(client):
    r = await client.post("/configs", json={"config": flag_body(), "actor": "alice"})
    assert r.status_code == 201
    assert (r.json()["label"], r.json()["actor"]) == ("v1", "alice")

    r = await client.get("/configs/new_checkout")
    assert r.status_code == 200 and r.json()["version"] == 1

    r = await client.post("/configs", json={"config": flag_body(), "actor": "bob"})
    assert r.status_code == 409 and r.json()["error"] == "ConfigExistsError"


async def test_api_validation_errors(client):
    r = await client.post("/configs", json={"config": flag_body(pct=150), "actor": "a"})
    assert r.status_code == 422
    r = await client.post("/configs", json={"config": flag_body(), "actor": ""})
    assert r.status_code == 422
    assert (await client.get("/configs/nope")).status_code == 404


async def test_api_update_diff_conflict_and_mismatch(client):
    await client.post("/configs", json={"config": flag_body(10), "actor": "alice"})
    r = await client.put("/configs/new_checkout", json={
        "config": flag_body(40), "actor": "bob", "comment": "ramp", "expected_version": 1,
    })
    assert r.status_code == 200
    body = r.json()
    assert body["version"] == 2
    assert body["changes"] == [{
        "path": "environments.prod.rollout_percentage", "op": "changed", "old": 10, "new": 40,
    }]

    stale = await client.put("/configs/new_checkout", json={
        "config": flag_body(60), "actor": "carol", "expected_version": 1,
    })
    assert stale.status_code == 409 and stale.json()["error"] == "VersionConflictError"

    noop = await client.put("/configs/new_checkout", json={"config": flag_body(40), "actor": "x"})
    assert noop.status_code == 409 and noop.json()["error"] == "NoChangeError"

    mismatch = await client.put(
        "/configs/new_checkout", json={"config": flag_body(5, key="other"), "actor": "x"}
    )
    assert mismatch.status_code == 422


async def test_api_rollback_history_and_diff(client):
    await client.post("/configs", json={"config": flag_body(10), "actor": "alice"})
    await client.put("/configs/new_checkout", json={"config": flag_body(50), "actor": "bob"})
    await client.put("/configs/new_checkout", json={"config": flag_body(100), "actor": "bob"})

    r = await client.post(
        "/configs/new_checkout/rollback", json={"target_version": 1, "actor": "oncall"}
    )
    assert r.status_code == 201
    assert (r.json()["version"], r.json()["action"], r.json()["rolled_back_to"]) == (
        4, "rollback", 1
    )

    hist = (await client.get("/configs/new_checkout/history")).json()
    assert [h["label"] for h in hist] == ["v1", "v2", "v3", "v4"]
    assert hist[0]["config"] == hist[3]["config"]

    v2 = await client.get("/configs/new_checkout/versions/2")
    assert v2.json()["config"]["environments"]["prod"]["rollout_percentage"] == 50

    d = (await client.get("/configs/new_checkout/diff", params={"from": 2, "to": 3})).json()
    assert d[0]["old"] == 50 and d[0]["new"] == 100

    r = await client.post(
        "/configs/new_checkout/rollback", json={"target_version": 99, "actor": "oncall"}
    )
    assert r.status_code == 404
    assert (await client.get("/configs/missing/history")).status_code == 404


async def test_api_evaluate_is_deterministic_and_reports_missing(client):
    await client.post("/configs", json={
        "config": flag_body(30, allow_users=["vip"], block_users=["banned"]), "actor": "a",
    })
    req = {"environment": "prod", "user_id": "user-7", "keys": ["new_checkout", "ghost"]}
    first = (await client.post("/evaluate", json=req)).json()
    again = (await client.post("/evaluate", json=req)).json()
    assert first == again
    assert first["missing"] == ["ghost"]
    res = first["results"][0]
    assert res["version"] == 1 and res["bucket"] == compute_bucket("new_checkout", "user-7")

    vip = (await client.post("/evaluate", json={**req, "user_id": "vip"})).json()
    assert vip["results"][0]["reason"] == "ALLOWLIST"
    banned = (await client.post("/evaluate", json={**req, "user_id": "banned"})).json()
    assert banned["results"][0]["reason"] == "BLOCKLIST"

    bad = await client.post("/evaluate", json={**req, "environment": "qa"})
    assert bad.status_code == 422


async def test_api_evaluate_uses_latest_version_after_rollback(client):
    await client.post("/configs", json={"config": flag_body(0), "actor": "a"})
    await client.put("/configs/new_checkout", json={"config": flag_body(100), "actor": "a"})
    req = {"environment": "prod", "user_id": "u1", "keys": ["new_checkout"]}
    assert (await client.post("/evaluate", json=req)).json()["results"][0]["value"] is True

    await client.post("/configs/new_checkout/rollback", json={"target_version": 1, "actor": "a"})
    res = (await client.post("/evaluate", json=req)).json()["results"][0]
    assert (res["value"], res["version"]) == (False, 3)


async def test_api_audit_summary(client):
    await client.post("/configs", json={"config": flag_body(20), "actor": "alice"})
    await client.put("/configs/new_checkout", json={"config": flag_body(40), "actor": "bob"})
    await client.post("/configs/new_checkout/rollback", json={"target_version": 1, "actor": "bob"})
    for i in range(100):
        await client.post(
            "/evaluate", json={"environment": "prod", "user_id": f"u{i}", "keys": ["new_checkout"]}
        )
    await client.post(  # log=false is not recorded
        "/evaluate", json={"environment": "prod", "user_id": "x", "keys": ["new_checkout"],
                           "log": False},
    )

    s = (await client.get("/audit/summary")).json()
    assert s["versions"]["by_action"] == {"create": 1, "update": 1, "rollback": 1}
    assert s["versions"]["by_actor"] == {"bob": 2, "alice": 1}
    assert s["evaluations"]["total"] == 100
    assert s["evaluations"]["per_flag"][0]["unique_users"] == 100

    future = (await client.get("/audit/summary", params={"since": "2999-01-01T00:00:00Z"})).json()
    assert future["versions"]["total_versions"] == 0
    assert future["evaluations"]["total"] == 0
