#!/usr/bin/env bash
# ConfigVault end-to-end demo: starts a throwaway server, walks through a
# flag's lifecycle (create -> ramp -> evaluate -> rollback -> audit), then stops.
#
# Usage (from the project root, venv active):  bash scripts/demo.sh
set -euo pipefail

PORT="${PORT:-8765}"
BASE="http://127.0.0.1:${PORT}"
PY="${PYTHON:-python}"
DB="demo.db"
H="Content-Type: application/json"

rm -f "$DB" "$DB-wal" "$DB-shm"
CONFIGVAULT_DB_URL="sqlite+aiosqlite:///./$DB" \
  "$PY" -m uvicorn configvault.main:app --port "$PORT" --log-level warning &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null || true; wait $SERVER_PID 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  curl -sf "$BASE/health" >/dev/null 2>&1 && break
  sleep 0.2
done

step() { printf '\n\033[1;36m== %s ==\033[0m\n' "$1"; }
show() { "$PY" -c "import json,sys; d=json.load(sys.stdin); $1"; }

step "1. Create flag new_checkout (prod: 10% rollout, VIP allow list)"
curl -s -X POST "$BASE/configs" -H "$H" -d '{
  "actor": "amos", "comment": "initial rollout",
  "config": {"key": "new_checkout", "default": false,
    "environments": {"prod": {"rollout_percentage": 10, "allow_users": ["vip-1"]},
                     "staging": {"rollout_percentage": 100}}}}' \
  | show 'print("{label} created by {actor}  checksum={checksum:.12}...".format(**d))'

step "2. Ramp prod to 50% (optimistic concurrency: expected_version=1)"
curl -s -X PUT "$BASE/configs/new_checkout" -H "$H" -d '{
  "actor": "amos", "comment": "ramp to 50%", "expected_version": 1,
  "config": {"key": "new_checkout", "default": false,
    "environments": {"prod": {"rollout_percentage": 50, "allow_users": ["vip-1"]},
                     "staging": {"rollout_percentage": 100}}}}' \
  | show 'print(d["label"]); [print("  {op:8} {path}: {old} -> {new}".format(**c)) for c in d["changes"]]'

step "3. A stale write is rejected (expected_version=1 again)"
curl -s -o /dev/null -w "  HTTP %{http_code} (conflict)\n" -X PUT "$BASE/configs/new_checkout" \
  -H "$H" -d '{"actor": "intern", "expected_version": 1,
  "config": {"key": "new_checkout", "default": false, "environments": {}}}'

step "4. Evaluate for a few users (deterministic SHA-256 buckets)"
for u in user-42 user-7 vip-1 user-1001; do
  curl -s -X POST "$BASE/evaluate" -H "$H" \
    -d "{\"environment\":\"prod\",\"user_id\":\"$u\",\"keys\":[\"new_checkout\"]}" \
    | show "r=d['results'][0]; print('  $u: value={value!s:5} reason={reason:10} bucket={bucket}'.format(**r))"
done

step "5. Simulate 1,000 users and measure the real rollout rate"
"$PY" - "$BASE" <<'PY'
import json, sys, urllib.request
base, on = sys.argv[1], 0
for i in range(1, 1001):
    body = json.dumps({"environment": "prod", "user_id": f"sim-{i}",
                       "keys": ["new_checkout"]}).encode()
    req = urllib.request.Request(base + "/evaluate", data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as resp:
        on += json.load(resp)["results"][0]["value"] is True
print(f"  {on} / 1000 users got the feature (target 50%)")
PY

step "6. Incident! Roll back to v1 (non-destructive: creates v3)"
curl -s -X POST "$BASE/configs/new_checkout/rollback" -H "$H" \
  -d '{"actor": "oncall", "target_version": 1, "comment": "checkout errors spiking"}' \
  | show 'print("{label} action={action} rolled_back_to=v{rolled_back_to}".format(**d))'

step "7. Full history"
curl -s "$BASE/configs/new_checkout/history" \
  | show '[print("  {label:3} {action:8} by {actor:7} {comment}".format(**v)) for v in d]'

step "8. Audit summary (pandas analytics)"
curl -s "$BASE/audit/summary" | show '
v, e = d["versions"], d["evaluations"]
print("  versions by action:", v["by_action"])
print("  versions by actor: ", v["by_actor"])
print("  top changed field: ", v["top_changed_fields"][0]["path"] if v["top_changed_fields"] else "-")
print("  evaluations:       ", e["total"], " by reason:", e["by_reason"])
for f in e["per_flag"]:
    print("  {key} [{environment}] on_rate={on_rate:.1%} unique_users={unique_users}".format(**f))
'

printf '\n\033[1;32mDemo complete.\033[0m For interactive docs run "uvicorn configvault.main:app" and open http://127.0.0.1:8000/docs\n'
