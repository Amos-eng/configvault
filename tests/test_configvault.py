"""ConfigVault test suite. Phase 1: evaluator."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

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