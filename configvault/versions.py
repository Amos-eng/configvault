"""Immutable versioning, structured diffs, rollbacks and pandas analytics."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from configvault.db import ConfigRecord, ConfigVersion, EvaluationLog, utcnow
from configvault.evaluator import EvaluationResult, FlagDefinition

Action = Literal["create", "update", "rollback"]
ChangeOp = Literal["added", "removed", "changed"]


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #
class VersionStoreError(Exception):
    """Base class for store errors."""


class ConfigNotFoundError(VersionStoreError):
    pass


class VersionNotFoundError(VersionStoreError):
    pass


class ConfigExistsError(VersionStoreError):
    pass


class NoChangeError(VersionStoreError):
    """The new payload is identical to the current version."""


class VersionConflictError(VersionStoreError):
    """expected_version did not match, or a concurrent writer won the race."""


class KeyMismatchError(VersionStoreError):
    pass


# --------------------------------------------------------------------------- #
# Schemas
# --------------------------------------------------------------------------- #
class FieldChange(BaseModel):
    path: str
    op: ChangeOp
    old: Any = None
    new: Any = None


class VersionInfo(BaseModel):
    key: str
    version: int
    label: str  # "v1", "v2", ...
    action: Action
    actor: str
    comment: str | None
    rolled_back_to: int | None
    checksum: str
    created_at: datetime
    config: FlagDefinition
    changes: list[FieldChange] = []  # diff vs the previous version


# --------------------------------------------------------------------------- #
# Hashing & diffing
# --------------------------------------------------------------------------- #
def canonical_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def checksum(data: Any) -> str:
    return hashlib.sha256(canonical_json(data).encode()).hexdigest()


def diff(old: Any, new: Any, path: str = "") -> list[FieldChange]:
    """Recursive field diff. Dicts recurse by key; lists and scalars compare whole."""
    if isinstance(old, dict) and isinstance(new, dict):
        changes: list[FieldChange] = []
        for k in sorted(set(old) | set(new), key=str):
            sub = f"{path}.{k}" if path else str(k)
            if k not in old:
                changes.append(FieldChange(path=sub, op="added", new=new[k]))
            elif k not in new:
                changes.append(FieldChange(path=sub, op="removed", old=old[k]))
            else:
                changes.extend(diff(old[k], new[k], sub))
        return changes
    if old != new:
        return [FieldChange(path=path or "$", op="changed", old=old, new=new)]
    return []


def _to_info(row: ConfigVersion, previous: ConfigVersion | None) -> VersionInfo:
    payload = json.loads(row.payload_json)
    prev_payload = json.loads(previous.payload_json) if previous else {}
    return VersionInfo(
        key=row.key,
        version=row.version,
        label=f"v{row.version}",
        action=row.action,  # type: ignore[arg-type]
        actor=row.actor,
        comment=row.comment,
        rolled_back_to=row.rolled_back_to,
        checksum=row.checksum,
        created_at=row.created_at,
        config=FlagDefinition.model_validate(payload),
        changes=diff(prev_payload, payload),
    )


# --------------------------------------------------------------------------- #
# Store
# --------------------------------------------------------------------------- #
class VersionStore:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self._sm = sessionmaker

    # ---- internal helpers ------------------------------------------------- #
    @staticmethod
    async def _record(session: AsyncSession, key: str) -> ConfigRecord:
        rec = await session.get(ConfigRecord, key)
        if rec is None:
            raise ConfigNotFoundError(key)
        return rec

    @staticmethod
    async def _version_row(session: AsyncSession, key: str, version: int) -> ConfigVersion:
        row = await session.scalar(
            select(ConfigVersion).where(
                ConfigVersion.key == key, ConfigVersion.version == version
            )
        )
        if row is None:
            raise VersionNotFoundError(f"{key} v{version}")
        return row

    async def _append(
        self,
        session: AsyncSession,
        rec: ConfigRecord,
        payload: dict[str, Any],
        action: Action,
        actor: str,
        comment: str | None,
        rolled_back_to: int | None = None,
    ) -> VersionInfo:
        current = await self._version_row(session, rec.key, rec.current_version)
        if checksum(payload) == current.checksum:
            raise NoChangeError(f"{rec.key} is already identical to v{current.version}")

        row = ConfigVersion(
            key=rec.key,
            version=rec.current_version + 1,
            payload_json=canonical_json(payload),
            checksum=checksum(payload),
            action=action,
            actor=actor,
            comment=comment,
            rolled_back_to=rolled_back_to,
        )
        session.add(row)
        rec.current_version = row.version
        rec.updated_at = utcnow()
        try:
            await session.commit()
        except IntegrityError as exc:  # another writer took this version number
            await session.rollback()
            raise VersionConflictError(f"concurrent write on {rec.key}") from exc
        return _to_info(row, current)

    # ---- writes ----------------------------------------------------------- #
    async def create(
        self, flag: FlagDefinition, actor: str, comment: str | None = None
    ) -> VersionInfo:
        payload = flag.model_dump(mode="json")
        async with self._sm() as session:
            if await session.get(ConfigRecord, flag.key) is not None:
                raise ConfigExistsError(flag.key)
            now = utcnow()
            session.add(
                ConfigRecord(
                    key=flag.key, current_version=1, created_by=actor,
                    created_at=now, updated_at=now,
                )
            )
            row = ConfigVersion(
                key=flag.key, version=1, payload_json=canonical_json(payload),
                checksum=checksum(payload), action="create", actor=actor,
                comment=comment, created_at=now,
            )
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                await session.rollback()
                raise ConfigExistsError(flag.key) from exc
            return _to_info(row, None)

    async def update(
        self,
        key: str,
        flag: FlagDefinition,
        actor: str,
        comment: str | None = None,
        expected_version: int | None = None,
    ) -> VersionInfo:
        if flag.key != key:
            raise KeyMismatchError(f"path key '{key}' != body key '{flag.key}'")
        async with self._sm() as session:
            rec = await self._record(session, key)
            if expected_version is not None and expected_version != rec.current_version:
                raise VersionConflictError(
                    f"expected v{expected_version}, current is v{rec.current_version}"
                )
            return await self._append(
                session, rec, flag.model_dump(mode="json"), "update", actor, comment
            )

    async def rollback(
        self, key: str, target_version: int, actor: str, comment: str | None = None
    ) -> VersionInfo:
        """Non-destructive: copies the target's payload into a NEW version."""
        async with self._sm() as session:
            rec = await self._record(session, key)
            target = await self._version_row(session, key, target_version)
            return await self._append(
                session, rec, json.loads(target.payload_json), "rollback", actor,
                comment or f"rollback to v{target_version}",
                rolled_back_to=target_version,
            )

    # ---- reads ------------------------------------------------------------ #
    async def get_current(self, key: str) -> VersionInfo:
        async with self._sm() as session:
            rec = await self._record(session, key)
            return await self._get(session, key, rec.current_version)

    async def get_version(self, key: str, version: int) -> VersionInfo:
        async with self._sm() as session:
            await self._record(session, key)
            return await self._get(session, key, version)

    async def _get(self, session: AsyncSession, key: str, version: int) -> VersionInfo:
        row = await self._version_row(session, key, version)
        prev = (
            await self._version_row(session, key, version - 1) if version > 1 else None
        )
        return _to_info(row, prev)

    async def history(self, key: str) -> list[VersionInfo]:
        async with self._sm() as session:
            await self._record(session, key)
            rows = (
                await session.scalars(
                    select(ConfigVersion)
                    .where(ConfigVersion.key == key)
                    .order_by(ConfigVersion.version)
                )
            ).all()
        infos, prev = [], None
        for row in rows:
            infos.append(_to_info(row, prev))
            prev = row
        return infos

    async def compare(self, key: str, from_version: int, to_version: int) -> list[FieldChange]:
        a = await self.get_version(key, from_version)
        b = await self.get_version(key, to_version)
        return diff(a.config.model_dump(mode="json"), b.config.model_dump(mode="json"))

    # ---- evaluation log --------------------------------------------------- #
    async def log_evaluation(
        self,
        result: EvaluationResult,
        version: int,
        user_id: str | None,
        tenant_id: str | None,
    ) -> None:
        async with self._sm() as session:
            session.add(
                EvaluationLog(
                    key=result.key, version=version, environment=result.environment.value,
                    user_id=user_id, tenant_id=tenant_id,
                    value_json=canonical_json(result.value), reason=result.reason.value,
                    rule_id=result.rule_id,
                )
            )
            await session.commit()

    # ---- pandas analytics ------------------------------------------------- #
    async def versions_frame(self) -> pd.DataFrame:
        async with self._sm() as session:
            rows = (
                await session.scalars(
                    select(ConfigVersion).order_by(ConfigVersion.key, ConfigVersion.version)
                )
            ).all()
        records = []
        prev: dict[str, dict[str, Any]] = {}
        for r in rows:
            payload = json.loads(r.payload_json)
            changes = diff(prev.get(r.key, {}), payload) if r.version > 1 else []
            prev[r.key] = payload
            records.append(
                {
                    "key": r.key, "version": r.version, "action": r.action,
                    "actor": r.actor, "created_at": r.created_at,
                    "fields_changed": len(changes),
                    "changed_paths": [c.path for c in changes],
                }
            )
        cols = ["key", "version", "action", "actor", "created_at",
                "fields_changed", "changed_paths"]
        return pd.DataFrame.from_records(records, columns=cols)

    async def evaluations_frame(self) -> pd.DataFrame:
        async with self._sm() as session:
            rows = (await session.scalars(select(EvaluationLog))).all()
        cols = ["key", "version", "environment", "user_id", "tenant_id",
                "value", "reason", "rule_id", "created_at"]
        return pd.DataFrame.from_records(
            [
                {
                    "key": r.key, "version": r.version, "environment": r.environment,
                    "user_id": r.user_id, "tenant_id": r.tenant_id,
                    "value": r.value_json, "reason": r.reason,
                    "rule_id": r.rule_id, "created_at": r.created_at,
                }
                for r in rows
            ],
            columns=cols,
        )

    async def audit_summary(self, since: datetime | None = None) -> dict[str, Any]:
        df = await self.versions_frame()
        if since is not None and not df.empty:
            df = df[df["created_at"] >= since]

        if df.empty:
            versions_part: dict[str, Any] = {
                "total_versions": 0, "total_configs": 0, "by_action": {},
                "by_actor": {}, "per_config": [], "top_changed_fields": [],
            }
        else:
            per_config = (
                df.groupby("key")
                .agg(
                    versions=("version", "count"),
                    latest_version=("version", "max"),
                    rollbacks=("action", lambda s: int((s == "rollback").sum())),
                    actors=("actor", "nunique"),
                    last_changed=("created_at", "max"),
                )
                .reset_index()
                .sort_values("versions", ascending=False)
            )
            per_config["last_changed"] = per_config["last_changed"].map(
                lambda t: t.isoformat()
            )
            top_fields = (
                df.explode("changed_paths")["changed_paths"].dropna().value_counts().head(10)
            )
            versions_part = {
                "total_versions": int(len(df)),
                "total_configs": int(df["key"].nunique()),
                "by_action": {k: int(v) for k, v in df["action"].value_counts().items()},
                "by_actor": {k: int(v) for k, v in df["actor"].value_counts().items()},
                "per_config": per_config.to_dict(orient="records"),
                "top_changed_fields": [
                    {"path": p, "count": int(c)} for p, c in top_fields.items()
                ],
            }

        ev = await self.evaluations_frame()
        if since is not None and not ev.empty:
            ev = ev[ev["created_at"] >= since]
        if ev.empty:
            evals_part: dict[str, Any] = {"total": 0, "by_reason": {}, "per_flag": []}
        else:
            per_flag = (
                ev.groupby(["key", "environment"])
                .agg(
                    evaluations=("reason", "size"),
                    unique_users=("user_id", "nunique"),
                    on_rate=("value", lambda s: round(float((s == "true").mean()), 4)),
                )
                .reset_index()
            )
            evals_part = {
                "total": int(len(ev)),
                "by_reason": {k: int(v) for k, v in ev["reason"].value_counts().items()},
                "per_flag": per_flag.to_dict(orient="records"),
            }

        return {"versions": versions_part, "evaluations": evals_part}
