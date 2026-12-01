"""Deterministic rollout and rule evaluator for ConfigVault.

Evaluation order for a flag in a given environment:
    1. Environment not configured  -> default value  (reason: ENV_NOT_CONFIGURED)
    2. Environment disabled        -> default value  (reason: DISABLED)
    3. User/tenant on block list   -> default value  (reason: BLOCKLIST)
    4. User/tenant on allow list   -> on value       (reason: ALLOWLIST)
    5. First matching context rule -> rule value     (reason: RULE_MATCH)
    6. Percentage rollout bucket   -> on value       (reason: ROLLOUT)
    7. Otherwise                   -> default value  (reason: DEFAULT)

Bucketing is SHA-256 based, so the same (flag, salt, unit id) always lands in
the same bucket on every machine and every process.
"""

from __future__ import annotations

import hashlib
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

BUCKET_SCALE = 10_000  # buckets 0..9999 give 0.01% rollout precision


class Environment(StrEnum):
    DEV = "dev"
    STAGING = "staging"
    PROD = "prod"


class Operator(StrEnum):
    EQ = "eq"
    NEQ = "neq"
    IN = "in"
    NOT_IN = "not_in"
    GT = "gt"
    GTE = "gte"
    LT = "lt"
    LTE = "lte"
    CONTAINS = "contains"
    STARTS_WITH = "starts_with"


class Reason(StrEnum):
    ENV_NOT_CONFIGURED = "ENV_NOT_CONFIGURED"
    DISABLED = "DISABLED"
    BLOCKLIST = "BLOCKLIST"
    ALLOWLIST = "ALLOWLIST"
    RULE_MATCH = "RULE_MATCH"
    ROLLOUT = "ROLLOUT"
    DEFAULT = "DEFAULT"


BucketBy = Literal["user_id", "tenant_id"]


# --------------------------------------------------------------------------- #
# Models
# --------------------------------------------------------------------------- #
class EvaluationContext(BaseModel):
    """Who/where a flag is being evaluated for."""

    model_config = ConfigDict(frozen=True)

    environment: Environment
    user_id: str | None = None
    tenant_id: str | None = None
    attributes: dict[str, Any] = Field(default_factory=dict)

    def lookup(self, attribute: str) -> Any:
        """Resolve an attribute; user_id / tenant_id / environment are built in."""
        if attribute == "user_id":
            return self.user_id
        if attribute == "tenant_id":
            return self.tenant_id
        if attribute == "environment":
            return self.environment.value
        return self.attributes.get(attribute)


class Condition(BaseModel):
    attribute: str
    operator: Operator
    value: Any

    @field_validator("value")
    @classmethod
    def _list_for_membership(cls, v: Any, info: Any) -> Any:
        op = info.data.get("operator")
        if op in (Operator.IN, Operator.NOT_IN) and not isinstance(v, list):
            raise ValueError(f"operator '{op}' requires a list value")
        return v


class Rule(BaseModel):
    """All conditions must match (AND). Optional rollout limits who gets the value."""

    id: str
    conditions: list[Condition] = Field(default_factory=list)
    value: Any
    rollout_percentage: float | None = Field(default=None, ge=0, le=100)


class EnvironmentConfig(BaseModel):
    enabled: bool = True
    value: Any = True  # the "on" value served by allow list / rollout
    allow_users: list[str] = Field(default_factory=list)
    block_users: list[str] = Field(default_factory=list)
    allow_tenants: list[str] = Field(default_factory=list)
    block_tenants: list[str] = Field(default_factory=list)
    rules: list[Rule] = Field(default_factory=list)
    rollout_percentage: float = Field(default=0, ge=0, le=100)
    bucket_by: BucketBy = "user_id"


class FlagDefinition(BaseModel):
    key: str = Field(min_length=1, pattern=r"^[a-zA-Z0-9_.\-]+$")
    default: Any = False
    salt: str = ""  # change to reshuffle buckets without renaming the flag
    environments: dict[Environment, EnvironmentConfig] = Field(default_factory=dict)


class EvaluationResult(BaseModel):
    key: str
    value: Any
    reason: Reason
    environment: Environment
    rule_id: str | None = None
    bucket: int | None = None  # 0..9999, when bucketing was performed


# --------------------------------------------------------------------------- #
# Bucketing
# --------------------------------------------------------------------------- #
def compute_bucket(flag_key: str, unit_id: str, salt: str = "") -> int:
    """Map (flag, salt, unit) to a stable bucket in [0, BUCKET_SCALE)."""
    digest = hashlib.sha256(f"{flag_key}:{salt}:{unit_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big") % BUCKET_SCALE


def in_rollout(bucket: int, percentage: float) -> bool:
    """Monotonic: anyone in at N% stays in at any M >= N%."""
    return bucket < round(percentage * BUCKET_SCALE / 100)


# --------------------------------------------------------------------------- #
# Condition matching
# --------------------------------------------------------------------------- #
def _matches(condition: Condition, ctx: EvaluationContext) -> bool:
    actual = ctx.lookup(condition.attribute)
    expected = condition.value
    op = condition.operator

    if actual is None:
        # Missing attributes only satisfy negative checks.
        return op in (Operator.NEQ, Operator.NOT_IN)

    try:
        match op:
            case Operator.EQ:
                return actual == expected
            case Operator.NEQ:
                return actual != expected
            case Operator.IN:
                return actual in expected
            case Operator.NOT_IN:
                return actual not in expected
            case Operator.GT:
                return actual > expected
            case Operator.GTE:
                return actual >= expected
            case Operator.LT:
                return actual < expected
            case Operator.LTE:
                return actual <= expected
            case Operator.CONTAINS:
                return expected in actual
            case Operator.STARTS_WITH:
                return str(actual).startswith(str(expected))
    except TypeError:
        return False  # e.g. comparing "abc" > 5 never matches
    return False


def rule_matches(rule: Rule, ctx: EvaluationContext) -> bool:
    return all(_matches(c, ctx) for c in rule.conditions)


# --------------------------------------------------------------------------- #
# Evaluation
# --------------------------------------------------------------------------- #
def _unit_id(env_cfg: EnvironmentConfig, ctx: EvaluationContext) -> str | None:
    return ctx.user_id if env_cfg.bucket_by == "user_id" else ctx.tenant_id


def evaluate(flag: FlagDefinition, ctx: EvaluationContext) -> EvaluationResult:
    def result(value: Any, reason: Reason, **extra: Any) -> EvaluationResult:
        return EvaluationResult(
            key=flag.key, value=value, reason=reason, environment=ctx.environment, **extra
        )

    env_cfg = flag.environments.get(ctx.environment)
    if env_cfg is None:
        return result(flag.default, Reason.ENV_NOT_CONFIGURED)
    if not env_cfg.enabled:
        return result(flag.default, Reason.DISABLED)

    # Block lists always win over allow lists.
    if (ctx.user_id and ctx.user_id in env_cfg.block_users) or (
        ctx.tenant_id and ctx.tenant_id in env_cfg.block_tenants
    ):
        return result(flag.default, Reason.BLOCKLIST)

    if (ctx.user_id and ctx.user_id in env_cfg.allow_users) or (
        ctx.tenant_id and ctx.tenant_id in env_cfg.allow_tenants
    ):
        return result(env_cfg.value, Reason.ALLOWLIST)

    unit = _unit_id(env_cfg, ctx)
    bucket = compute_bucket(flag.key, unit, flag.salt) if unit else None

    for rule in env_cfg.rules:
        if not rule_matches(rule, ctx):
            continue
        if rule.rollout_percentage is None:
            return result(rule.value, Reason.RULE_MATCH, rule_id=rule.id, bucket=bucket)
        if bucket is not None and in_rollout(bucket, rule.rollout_percentage):
            return result(rule.value, Reason.RULE_MATCH, rule_id=rule.id, bucket=bucket)
        # Matched but outside the rule's rollout: keep checking later rules.

    if bucket is not None and in_rollout(bucket, env_cfg.rollout_percentage):
        return result(env_cfg.value, Reason.ROLLOUT, bucket=bucket)
    if bucket is None and env_cfg.rollout_percentage >= 100:
        return result(env_cfg.value, Reason.ROLLOUT)  # 100% includes anonymous

    return result(flag.default, Reason.DEFAULT, bucket=bucket)