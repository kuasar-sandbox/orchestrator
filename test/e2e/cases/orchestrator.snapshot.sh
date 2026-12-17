#!/usr/bin/env bash
# e2e-requires: ["bpf-map","bpf-tc","cgroup-v2","docker","journald","kvm","netns","systemd","tun","userfaultfd"]
set -euo pipefail
. "${E2E_LIB:?}/orchestrator/execute_env.sh"
. "$SCRIPT_DIR/execute_checkpoint.sh"
write_orchestrator_config unset controller
# This lifecycle case builds one 6 GiB template. Admit that serial startup
# on a 12 GiB developer host using the same fixture policy as checkpoint E2E.
sed -i '/^resource_listen:$/a\  watermarks: { startup_factor: 0.8 }' "$WORK/config.yaml"
start_orchestrator "$WORK/orch.log"
wait_mmds_listener
"$BIN/node-ctl" manifest-key add --socket "$WORK/node-ctl.socket" "$MK" >/dev/null
. "$SCRIPT_DIR/execute_template.sh"
build_ready_template
CHECKPOINT_COLD_RUN=$(run_argv_count)
create_guest "$(python3 - "$TEMPLATE" <<'PY_BODY'
import json,sys
print(json.dumps({"templateID":sys.argv[1],"timeout":120,"metadata":{"kuasar-sandbox.restore":json.dumps({"prefetch":"memory"})}}))
PY_BODY
)"
EXEC_TOKEN="$(issue_exec_session "$SID" "$AK")"
exec_through_connect "$SID" "$EXEC_TOKEN" "READY_$RANDOM"
wait_sandbox_state "$SID" running 1200 || fail "sandbox did not reach running"
assert_checkpoint_run "$CHECKPOINT_COLD_RUN" "$SID" || fail "cold run checkpoint arguments"
MARK="STATE_$RANDOM"
. "$SCRIPT_DIR/guest_service.sh"
start_freeze_service
PERSIST="PERSIST_$MARK"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" "echo $PERSIST > /home/user/persist.txt" >"$WORK/wr.out"
grep -q 'EXIT_CODE 0' "$WORK/wr.out" || fail "write snapshot marker"
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{}')
[ "$code" = 204 ] || fail "baseline snapshot=$code"
wait_paused_cleanup "$SID" || fail "baseline cleanup"
B_LOCAL="$CHECKPOINT_ROOT/$SID/checkpoint/$SID.snapshot"
B_ARTIFACT="$(readlink -f "$B_LOCAL")"
B_LOCAL_PAIR=$(checkpoint_pair "$SID" snapshot "$B_LOCAL") || fail "invalid B capture pair"
"$BIN/sandbox-ctl" info --json "$B_LOCAL" >"$WORK/b-local.json"
checkpoint_local_metadata "$SID" "$WORK/b-checkpoint.json"
PYTHONPATH="$SCRIPT_DIR" python3 - "$B_ARTIFACT" >"$WORK/b-memory.json" <<'PY_B_MEMORY'
import json, sys
from disk_checkpoint import memory_version
print(json.dumps(memory_version(sys.argv[1])))
PY_B_MEMORY
exec_through_connect "$SID" "$EXEC_TOKEN" "BASELINE_RESTORE_$RANDOM"
EXACT_EXEC_TOKEN="$(issue_exec_session "$SID" "$AK" '{"conditions":[{"expr":"request.argv == [\"/bin/true\"]"}]}')"
# ---- local B -> cumulative W -> independent portable publication --------
# The second local Pause keeps memory self separate and creates a fresh version
# in the same DIFF. The W-only marker proves the new version captures its writes.
W_DISK_PERSIST="W_DISK_PERSIST_$RANDOM"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "echo $W_DISK_PERSIST > /home/user/working-set-disk.txt" >"$WORK/w-disk-write.out" 2>&1 || true
grep -q 'EXIT_CODE 0' "$WORK/w-disk-write.out" \
    || { sed 's/^/  guest| /' "$WORK/w-disk-write.out"; fail "write W-only disk marker"; }
# Retire B's S/E carriers before promotion: W owns a cumulative version and
# must publish without reopening obsolete local history.
PORTABLE_W_CALL=$(snapshot_argv_count)
freeze_service_probe || fail "envd freeze service disappeared before portable W pause"
FREEZE_COUNTER_BEFORE_W=$FREEZE_COUNTER
FREEZE_OBSERVATION_START_W=$(freeze_service_clock)
PORTABLE_W_RUN_ID=$(sandbox_run_id "$SID")
[ -n "$PORTABLE_W_RUN_ID" ] || fail "working-set source runner id is empty"
code=$(req POST "/sandboxes/$SID/pause" "$AK" \
    '{"memory":true,"checkpoint_merge_ref":false,"checkpoint_drop_caches":false}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "portable W pause=$code (want 204)"; }
assert_snapshot_argv "$PORTABLE_W_CALL" \
    checkpoint create --json --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" --snapshot=true \
    --drop-caches=false \
    || fail "portable W Pause policy did not reach sandbox-ctl exactly"
W_PORTABLE_LOCAL="$CHECKPOINT_ROOT/$SID/checkpoint/$SID.snapshot"
[ -f "$W_PORTABLE_LOCAL" ] || fail "working-set Pause did not create $W_PORTABLE_LOCAL"
W_PORTABLE_ARTIFACT="$(readlink -f "$W_PORTABLE_LOCAL")"
[ "$W_PORTABLE_ARTIFACT" != "$B_ARTIFACT" ] || fail "working-set W reused B memory self"
"$BIN/sandbox-ctl" info --json "$W_PORTABLE_LOCAL" >"$WORK/w-portable-local.json" \
    || fail "local working-set W is unreadable"
PORTABLE_W_UNIT="${RUNNER_PREFIX}$PORTABLE_W_RUN_ID.service"
wait_unit_journal_contains "$PORTABLE_W_UNIT" \
    'quiesce: guest acked (drop_caches=skipped' "$WORK/w-portable-local.journal" \
    || { tail -40 "$WORK/w-portable-local.journal" | sed 's/^/  unit| /'; fail "working-set Pause did not preserve guest page cache"; }
wait_paused_cleanup "$SID" || fail "W checkpoint cleanup did not finish"
FREEZE_PAUSED_W=$(freeze_service_clock)
checkpoint_local_metadata "$SID" "$WORK/w-checkpoint.json"
B_RUNTIME_ARTIFACT=$(PYTHONPATH="$SCRIPT_DIR" python3 - "$WORK/b-local.json" "$WORK/w-portable-local.json" "$B_LOCAL_PAIR" "$WORK/b-checkpoint.json" "$WORK/w-checkpoint.json" "$W_PORTABLE_ARTIFACT" "$WORK/b-memory.json" <<'PY'
import json, os, sys
from disk_checkpoint import memory_version, wait_memory_collected

with open(sys.argv[1], encoding="utf-8") as source:
    parent = json.load(source)
with open(sys.argv[2], encoding="utf-8") as source:
    working = json.load(source)

parent_refs = parent.get("FromRefs") or []
memory_refs = working.get("FromRefs") or []
# The frozen descriptor retains its input identity; both the local cumulative
# version and publication preserve only the external baseline in snapshot.cfg.
if memory_refs != parent_refs:
    raise SystemExit(f"working-set external suffix={memory_refs!r}, want {parent_refs!r}")
evidence = memory_version(sys.argv[6])
descriptor = evidence["descriptor"]
parent_ref = json.loads(sys.argv[3])[2]
expected_parent = "file://" + os.path.join(os.path.dirname(sys.argv[6]), parent_ref.split("@runtime:", 1)[0].removeprefix("file://"))
assert descriptor.get("parents") == [expected_parent], (descriptor, expected_parent)
assert not descriptor.get("working_set", False), descriptor
parent_path = expected_parent.removeprefix("file://").split("@", 1)[0]
previous = json.load(open(sys.argv[7]))
parent_descriptor = previous["descriptor"]
assert evidence["version"]["diff_id"] == previous["version"]["diff_id"], (evidence, previous)
assert evidence["version"]["generation"] > previous["version"]["generation"], (evidence, previous)
assert descriptor["memory_id"] != parent_descriptor["memory_id"], (descriptor, parent_descriptor)

with open(sys.argv[4], encoding="utf-8") as source:
    before = json.load(source)
with open(sys.argv[5], encoding="utf-8") as source:
    after = json.load(source)
assert before["checkpoint_id"] != after["checkpoint_id"], (before, after)
assert descriptor["checkpoint_id"] == after["checkpoint_id"], (descriptor, after)
assert parent_descriptor["checkpoint_id"] == before["checkpoint_id"], (parent_descriptor, before)
assert before["root"] == after["root"], (before, after)
assert (before.get("disks") or []) == (after.get("disks") or []), (before, after)
assert before["artifact"] != after["artifact"], (before, after)
# wait_paused_cleanup already proved RunDir is gone. Holder-protected BaseDir
# garbage is collected asynchronously after saving, without delaying Pause.
print("checkpoint GC:", json.dumps(wait_memory_collected(os.path.dirname(sys.argv[6]),
      descriptor["memory_id"], [before["artifact"], parent_path])), file=sys.stderr)
print(before["artifact"])
PY
) || fail "local B/W graph validation failed"
[ ! -e "$B_RUNTIME_ARTIFACT" ] || fail "obsolete B runtime metadata remains after managed checkpoint cleanup: $B_RUNTIME_ARTIFACT"
[ ! -e "$B_ARTIFACT" ] || fail "obsolete B memory carrier remains after cumulative W localized"
echo "==> PASS: W preserves memory in the same DIFF with a new version and retires obsolete B S/E carriers"

W_LOCAL_PAIR=$(checkpoint_pair "$SID" snapshot "$W_PORTABLE_LOCAL") || fail "invalid W capture pair"
W_RUNTIME_REF=$(checkpoint_runtime_ref "$W_LOCAL_PAIR" "$CHECKPOINT_ROOT/$SID/checkpoint")
PROMOTION_TOKEN=$(E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" \
    --keep-source --socket "$WORK/node-ctl.socket") \
    || fail "independent keep-source export of local W failed"
case "$PROMOTION_TOKEN" in kmt1.*) ;; *) fail "export-sandbox returned a non-KMT result" ;; esac
# The sealed KMT token hides its artifact ref, so publish once more as a
# template id (plain <profile>-<kind>-<base64url(ref)>) to learn the portable
# ref the export produced.
W_TEMPLATE_ID=$(E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" \
    --keep-source --to-template --socket "$WORK/node-ctl.socket") \
    || fail "template export of retained W failed"
PORTABLE_W_REF=$(python3 - "$W_TEMPLATE_ID" <<'PY'
import base64, sys
parts = sys.argv[1].split("-", 2)
if len(parts) != 3:
    raise SystemExit(f"template id {sys.argv[1]!r}: want <profile>-<kind>-<base64url-ref>")
print(base64.urlsafe_b64decode(parts[2] + "=" * (-len(parts[2]) % 4)).decode())
PY
) || fail "W template id did not decode to a portable ref"
PORTABLE_W_KEY="${PORTABLE_W_REF#manifest://}"
# Runtime scheduling metadata does not change the Manifest lookup key.
PORTABLE_W_KEY="${PORTABLE_W_KEY%%@runtime:*}"
[[ "$PORTABLE_W_REF" == manifest://* && "$PORTABLE_W_KEY" =~ ^[0-9a-f]{64}$ ]] \
    || fail "published W ref is not manifest://<64hex>: $PORTABLE_W_REF"
# After paused cleanup, keep-source publication must preserve the resume pair
# and its necessary local checkpoint through both exports (#336).
[ "$(checkpoint_pair "$SID" snapshot "$W_PORTABLE_LOCAL")" = "$W_LOCAL_PAIR" ] \
    || fail "keep-source export rewrote the W S/E pair"
[ -e "$CHECKPOINT_ROOT/$SID/checkpoint" ] || fail "keep-source export removed the retained W checkpoint"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$PORTABLE_W_REF" >"$WORK/w-portable-manifest.json" \
    || fail "published W is not readable from the manifest store"
PORTABLE_LAYER_SUMMARY=$(python3 - "$WORK/w-portable-manifest.json" "$WORK/b-local.json" "$PORTABLE_W_REF" <<'PY'
import json, re, sys
with open(sys.argv[1], encoding="utf-8") as source:
    working = json.load(source)
with open(sys.argv[2], encoding="utf-8") as source:
    parent = json.load(source)
refs = working.get("FromRefs") or []
parent_refs = parent.get("FromRefs") or []
if refs != parent_refs:
    raise SystemExit(
        f"portable W from_refs={refs!r}, want the unchanged external baseline {parent_refs!r}"
    )
invalid_refs = [ref for ref in refs if re.fullmatch(r"manifest://[0-9a-f]{64}", ref) is None]
if invalid_refs:
    raise SystemExit(f"portable W has non-manifest memory refs: {invalid_refs!r}")
assert refs and sys.argv[3].split("@runtime:", 1)[0] not in refs, refs
print(refs[0][len("manifest://"):], len(refs))
PY
) || fail "portable W/B layer validation failed"
read -r PORTABLE_BASELINE_KEY PORTABLE_PARENT_LAYERS <<<"$PORTABLE_LAYER_SUMMARY"
echo "==> PASS: independent keep-source export published cumulative W with its external baseline"

exec_argv_denied_through_connect "$SID" "$EXACT_EXEC_TOKEN"
wait_sandbox_state "$SID" paused 20 \
    || fail "condition-denied direct exec resumed the paused sandbox"
wait_proxy_traffic_stats "$SID" paused \
    || fail "condition-denied direct exec changed paused traffic accounting"
RESUME_MARK="PORTABLE_W_RESUME_$RANDOM"
W_RESUME_RUN_CALL=$(run_argv_count)
FREEZE_RESUME_W=$(freeze_service_clock)
exec_through_connect "$SID" "$EXEC_TOKEN" "$RESUME_MARK"
resumed=""
for _ in $(seq 1 90); do
    code=$(curl -sS --max-time 1 --unix-socket "$ENVD_SOCK" \
        -o /dev/null -w '%{http_code}' http://envd/health 2>/dev/null || true)
    case "$code" in 200|204) resumed=1; break ;; esac
    sleep 0.5
done
[ -n "$resumed" ] || fail "retained W did not resume from its local checkpoint"
freeze_service_probe || fail "envd freeze service/listener missing after retained W resume"
FREEZE_COUNTER_AFTER_W=$FREEZE_COUNTER
FREEZE_DELTA_W=$((FREEZE_COUNTER_AFTER_W - FREEZE_COUNTER_BEFORE_W))
freeze_service_assert_window "$FREEZE_COUNTER_BEFORE_W" "$FREEZE_COUNTER_AFTER_W" \
    "$FREEZE_OBSERVATION_START_W" "$FREEZE_PAUSED_W" "$FREEZE_RESUME_W" \
    || fail "envd service counter advanced while paused"
sleep 1
freeze_service_probe || fail "envd freeze service stopped after retained W resume"
[ "$FREEZE_COUNTER" -gt "$FREEZE_COUNTER_AFTER_W" ] \
    || fail "envd freeze service did not resume counter after retained W resume"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" "cat /home/user/persist.txt" \
    >"$WORK/portable-read.out" 2>&1 || true
grep -q "$PERSIST" "$WORK/portable-read.out" || { sed 's/^/  guest| /' "$WORK/portable-read.out"; fail "retained W lost guest state"; }
# The cumulative memory intentionally retained guest cache, so evict it before
# reading the W-only file. This makes the assertion prove the retained local
# checkpoint's disk artifact, independently of the restored memory self/lower chain.
"$BIN/sandbox-ctl" exec --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" -- /bin/sh -c \
    'sync && echo 3 > /proc/sys/vm/drop_caches && cat /home/user/working-set-disk.txt' \
    >"$WORK/portable-disk-read.out" 2>&1 || true
grep -q "$W_DISK_PERSIST" "$WORK/portable-disk-read.out" \
    || { sed 's/^/  guest| /' "$WORK/portable-disk-read.out"; fail "retained W lost merged W-only disk state"; }
W_RESUME_RUN_ID=$(sandbox_run_id "$SID")
[ -n "$W_RESUME_RUN_ID" ] || fail "retained W resume runner id is empty"
# The runner's restore source must be the retained local checkpoint — the same
# ref the source row kept. Its memory prefetch must not be manifest-backed; a
# local artifact stream does not expose the prefetch capability, so accept
# either backend=file prefetch log variant (started or skipped).
assert_run_source_mode "$W_RESUME_RUN_CALL" "$SID" restore \
    || fail "retained W resume did not execute run --restore"
assert_run_option_value "$W_RESUME_RUN_CALL" "$SID" "--restore" "$W_RUNTIME_REF" \
    || fail "retained W resume did not select the retained local checkpoint"
W_RESUME_UNIT="${RUNNER_PREFIX}$W_RESUME_RUN_ID.service"
# The prefetch identity ("backend=file parent_layers=N") is emitted whether or
# not the local stream exposes the prefetch capability; vhost disk stats also
# log "backend=...", so anchor on parent_layers to match the memory line only.
wait_unit_journal_contains "$W_RESUME_UNIT" \
    "backend=file parent_layers=" "$WORK/keep-source-w.journal" \
    || { tail -40 "$WORK/keep-source-w.journal" | sed 's/^/  unit| /'; fail "retained W resume did not use the local checkpoint as its memory backend"; }
MANIFEST_PREFETCH_COUNT=$(grep -Fc 'memory prefetch started backend=manifest' "$WORK/keep-source-w.journal" || true)
[ "$MANIFEST_PREFETCH_COUNT" = "0" ] || fail "retained W resume prefetched $MANIFEST_PREFETCH_COUNT memory layer(s) from the manifest store, want no manifest memory prefetch"
echo "==> PASS: keep-source W resumed envd-managed PID/listener from its retained local checkpoint (frozen delta=$FREEZE_DELTA_W); no manifest-backed memory prefetch"

code=$(req DELETE "/sandboxes/$SID" "$AK"); [ "$code" = "204" ] || fail "kill first sandbox before KMT import=$code (want 204)"
wait_sandbox_state "$SID" missing 120 || fail "Sandbox delete finalizer retained durable row"
[ ! -e "$EXECUTE_RUN_ROOT/sandboxes/$SID" ] || fail "Sandbox delete retained RunDir"
[ ! -e "$WORK/lib/sandboxes/$SID" ] || fail "Sandbox delete retained BaseDir"
[ ! -e "$CHECKPOINT_ROOT/$SID/checkpoint" ] || fail "Sandbox delete retained the keep-source checkpoint"
[ -f "$WORK/lib/node-ctl.db" ] || fail "Sandbox cleanup removed node-level database"
[ -S "$WORK/node-ctl.socket" ] || fail "Sandbox cleanup removed node-level config socket"
unset EXEC_TOKEN

echo "==> KMT missing import -> paused -> durable starting -> asynchronous restore"
code=$(curl -sS --noproxy '*' --max-time 30 -o "$WORK/resp.body" -w '%{http_code}' \
    -X POST -H "Host: api.$DOMAIN" -H "X-API-KEY: $AK" \
    -H "X-Kuasar-Migration-Token: $PROMOTION_TOKEN" \
    -H 'Content-Type: application/json' --data '{"timeout":119}' \
    "http://127.0.0.1:$PORT/sandboxes/$SID/connect")
[ "$code" = "200" ] || { cat "$WORK/resp.body"; fail "KMT Connect=$code (want 200)"; }
[ "$(json_field "$WORK/resp.body" sandboxID)" = "$SID" ] || fail "KMT Connect changed sandbox identity"
ENVD_TOKEN=$(json_field "$WORK/resp.body" envdAccessToken)
KMT_RETURN_STATE="$(sandbox_state "$SID")"
case "$KMT_RETURN_STATE" in starting|running) ;; *) fail "KMT Connect returned with state=$KMT_RETURN_STATE";; esac
KMT_EXEC_TOKEN="$(issue_exec_session "$SID" "$AK")" || fail "issue exec capability during KMT starting"
rm -f "$WORK/exec-session.secret"
KMT_MARK="KMT_RESTORE_$RANDOM"
exec_through_connect "$SID" "$KMT_EXEC_TOKEN" "$KMT_MARK"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" "cat /home/user/persist.txt" >"$WORK/kmt-read.out" 2>&1 || true
grep -q "$PERSIST" "$WORK/kmt-read.out" \
    || { sed 's/^/  guest| /' "$WORK/kmt-read.out"; fail "KMT restore lost portable guest state"; }
wait_sandbox_state "$SID" running 20 || fail "KMT restore did not commit running"
# The source resumed from its retained local checkpoint above; the KMT import
# is what proves the published portable artifact: it must restore from the
# manifest store, prefetching exactly the W self layer (#336).
KMT_RESTORE_RUN_ID=$(sandbox_run_id "$SID")
[ -n "$KMT_RESTORE_RUN_ID" ] || fail "KMT restore runner id is empty"
KMT_RESTORE_UNIT="${RUNNER_PREFIX}$KMT_RESTORE_RUN_ID.service"
wait_unit_journal_contains "$KMT_RESTORE_UNIT" \
    "memory prefetch started backend=manifest parent_layers=$PORTABLE_PARENT_LAYERS key=$PORTABLE_W_KEY" \
    "$WORK/kmt-w.journal" || { tail -40 "$WORK/kmt-w.journal" | sed 's/^/  unit| /'; fail "KMT restore did not prefetch W self from the manifest store"; }
KMT_MANIFEST_PREFETCH_COUNT=$(grep -Fc 'memory prefetch started backend=manifest' "$WORK/kmt-w.journal" || true)
[ "$KMT_MANIFEST_PREFETCH_COUNT" = "1" ] || fail "KMT restore started $KMT_MANIFEST_PREFETCH_COUNT manifest prefetches, want W self only"
grep -Fq "memory prefetch started backend=manifest parent_layers=$PORTABLE_PARENT_LAYERS key=$PORTABLE_BASELINE_KEY" \
    "$WORK/kmt-w.journal" && fail "KMT restore prefetched the external memory baseline"
echo "==> PASS: KMT Connect returned at $KMT_RETURN_STATE; immediate native exec parked, portable state restored, prefetch targeted W self only"
code=$(req DELETE "/sandboxes/$SID" "$AK"); [ "$code" = "204" ] || fail "kill KMT-imported sandbox=$code (want 204)"
wait_sandbox_state "$SID" missing 120 || fail "KMT sandbox delete finalizer retained durable row"
unset KMT_EXEC_TOKEN
SID_UNSET="$SID"

# ---- local Pause -> local restore -> Bundle and Store delivery ---------------
stop_orchestrator
write_orchestrator_config unset controller bundle
cat >> "$WORK/config.yaml" <<'EOF'
  merge_ref: false
EOF
start_orchestrator "$WORK/orch-bundle.log"
wait_mmds_listener

BUNDLE_COLD_RUN=$(run_argv_count)
code=$(req POST /sandboxes "$AK" "{\"templateID\":\"$TEMPLATE\",\"timeout\":120}")
[ "$code" = "201" ] || { cat "$WORK/resp.body"; fail "bundle create=$code"; }
SID=$(json_field "$WORK/resp.body" sandboxID)
ENVD_TOKEN=$(json_field "$WORK/resp.body" envdAccessToken)
ENVD_SOCK="$EXECUTE_RUN_ROOT/sandboxes/$SID/envd.sock"
EXEC_TOKEN="$(issue_exec_session "$SID" "$AK")" || fail "issue bundle sandbox exec capability"
exec_through_connect "$SID" "$EXEC_TOKEN" "BUNDLE_START_$RANDOM"
wait_sandbox_state "$SID" running 20 || fail "bundle sandbox did not reach running"
assert_checkpoint_run "$BUNDLE_COLD_RUN" "$SID" || fail "bundle cold run checkpoint arguments"
BUNDLE_PERSIST="BUNDLE_PERSIST_$RANDOM"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "echo $BUNDLE_PERSIST > /home/user/bundle-persist.txt" >"$WORK/bundle-write.out" 2>&1 || true
grep -q 'EXIT_CODE 0' "$WORK/bundle-write.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-write.out"; fail "write bundle marker"; }

BUNDLE_CALL=$(snapshot_argv_count)
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "bundle pause=$code"; }
assert_snapshot_argv "$BUNDLE_CALL" \
    checkpoint create --json --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" --snapshot=true \
    || fail "bundle Pause capture arguments changed"
BUNDLE_LOCAL="$CHECKPOINT_ROOT/$SID/checkpoint/$SID.snapshot"
[ -L "$BUNDLE_LOCAL" ] || fail "bundle Pause did not retain $BUNDLE_LOCAL symlink"
BUNDLE_TARGET=$(readlink -f "$BUNDLE_LOCAL")
case "$BUNDLE_TARGET" in *.snapshot) ;; *) fail "expected local S descriptor: $BUNDLE_TARGET" ;; esac
BUNDLE_A_KEY=$(basename "$BUNDLE_TARGET" .snapshot)
BUNDLE_A_PAIR=$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL") || fail "invalid Bundle A capture pair"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$BUNDLE_LOCAL" >"$WORK/bundle-local.json" \
    || fail "local checkpoint is unreadable"

BUNDLE_RESTORE_RUN=$(run_argv_count)
exec_through_connect "$SID" "$EXEC_TOKEN" "BUNDLE_RESTORE_$RANDOM"
wait_sandbox_state "$SID" running 20 || fail "local checkpoint did not restore"
assert_checkpoint_run "$BUNDLE_RESTORE_RUN" "$SID" || fail "bundle restore checkpoint arguments"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "cat /home/user/bundle-persist.txt" >"$WORK/bundle-read.out" 2>&1 || true
grep -q "$BUNDLE_PERSIST" "$WORK/bundle-read.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-read.out"; fail "local checkpoint restore lost guest state"; }

BUNDLE_B_CALL=$(snapshot_argv_count)
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "bundle B pause=$code"; }
assert_snapshot_argv "$BUNDLE_B_CALL" \
    checkpoint create --json --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" --snapshot=true \
    || fail "bundle B Pause capture arguments changed"
BUNDLE_B_TARGET=$(readlink -f "$BUNDLE_LOCAL")
BUNDLE_B_KEY=$(basename "$BUNDLE_B_TARGET" .snapshot)
[[ "$BUNDLE_B_TARGET" == *.snapshot && "$BUNDLE_B_KEY" =~ ^[0-9a-f]{64}$ ]] \
    || fail "bundle B target must be a local descriptor: $BUNDLE_B_TARGET"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$BUNDLE_B_TARGET" >"$WORK/bundle-b.json" || fail "bundle B snapshot.cfg is unreadable"
BUNDLE_B_PAIR=$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL") || fail "invalid Bundle B capture pair"
# The local checkpoint records cumulative memory. Its public snapshot.cfg
# retains only the external suffix, and B can retire the obsolete A carriers.
python3 - "$WORK/bundle-b.json" "$WORK/bundle-local.json" "$BUNDLE_A_PAIR" "$BUNDLE_B_PAIR" "$BUNDLE_B_KEY" <<'PY_BUNDLE_LOCAL_B' \
    || fail "local checkpoint B changed its external suffix or capture identity"
import json, sys
current, first = (json.load(open(path)) for path in sys.argv[1:3])
assert (current.get("FromRefs") or []) == (first.get("FromRefs") or []), (current, first)
before, after = (json.loads(raw) for raw in sys.argv[3:5])
assert after[2].split("@runtime:", 1)[0] in {
    f"file://{sys.argv[5]}.snapshot@{scheme}:{sys.argv[5]}" for scheme in ("digest", "hmac")
}, after
assert ".sandbox@" in after[3] and "@manifest:" not in after[3], after
assert before[2].split("@runtime:", 1)[0] != after[2].split("@runtime:", 1)[0] and before[3] != after[3], (before, after)
PY_BUNDLE_LOCAL_B
PYTHONPATH="$SCRIPT_DIR" python3 - "$BUNDLE_B_TARGET" "$BUNDLE_TARGET" <<'PY_BUNDLE_GC'
import json, pathlib, sys
from disk_checkpoint import memory_version, wait_memory_collected
evidence = memory_version(sys.argv[1])
print(json.dumps(wait_memory_collected(pathlib.Path(sys.argv[1]).parent,
      evidence["descriptor"]["memory_id"], [sys.argv[2]])))
PY_BUNDLE_GC

# Publication materializes the cumulative memory in one portable root. A named
# location stores each logical object in its own Bundle; obsolete A is absent.
BUNDLE_PUBLISH_DIR="$WORK/bundle-portable"
BUNDLE_B_PORTABLE_REF=$(MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" publish --quiet \
    --manifest-config "$WORK/manifest.yaml" --mode bundle --to-ref-location "bundle=file://$BUNDLE_PUBLISH_DIR" "$BUNDLE_B_TARGET") \
    || fail "publish local checkpoint B to portable Bundle graph"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    --ref-location "bundle=file://$BUNDLE_PUBLISH_DIR" "$BUNDLE_B_PORTABLE_REF" >"$WORK/bundle-b-portable.json" \
    || fail "portable Bundle B is unreadable"
[ "$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL")" = "$BUNDLE_B_PAIR" ] \
    || fail "portable Bundle B publication changed the retained local pair"
python3 - "$WORK/bundle-b-portable.json" "$WORK/bundle-local.json" "$BUNDLE_PUBLISH_DIR" "$BUNDLE_B_PORTABLE_REF" "$BUNDLE_A_KEY" "$BUNDLE_B_KEY" <<'PY_BUNDLE_B' \
    || fail "portable Bundle B did not preserve the external baseline"
import json, pathlib, re, sys, zipfile
with open(sys.argv[1], encoding="utf-8") as stream:
    cfg = json.load(stream)
with open(sys.argv[2], encoding="utf-8") as stream:
    parent = json.load(stream)
refs, suffix = cfg.get("FromRefs") or [], parent.get("FromRefs") or []
if refs != suffix:
    raise SystemExit(f"B memory refs={refs!r}, want inherited baseline {suffix!r}")
def located_key(ref):
    match = re.fullmatch(r"file://([0-9a-f]{64})\.bundle@manifest:\1@location:bundle", ref) if isinstance(ref, str) else None
    if not match:
        raise SystemExit(f"not a canonical published Bundle selector: {ref!r}")
    return match[1]
# The full root has already been opened by sandbox-ctl info above.
root = located_key(sys.argv[4].split("@runtime:", 1)[0])
if "manifest://" + root in refs:
    raise SystemExit("memory graph references its own root")
if root in sys.argv[5:]:
    raise SystemExit("portable B reused a full local Snapshot as root")
for key in (root,):
    with zipfile.ZipFile(pathlib.Path(sys.argv[3]) / (key + ".bundle")) as archive:
        names = set(archive.namelist())
    if "bundle/refs" in names:
        raise SystemExit("portable Bundle unexpectedly retained external Bundle locations")
    if {name for name in names if name.startswith("manifest/")} != {"manifest/" + key}:
        raise SystemExit(f"portable Bundle is not the exact single-root carrier {key!r}")
def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for nested in value.values():
            yield from strings(nested)
    elif isinstance(value, list):
        for nested in value:
            yield from strings(nested)
bad = [value for value in strings(cfg) if value.startswith("file://") and "@manifest:" in value and
       re.fullmatch(r"file://([0-9a-f]{64})\.bundle@manifest:\1@location:bundle", value) is None]
if bad:
    raise SystemExit(f"unpublished physical Bundle selectors leaked into snapshot.cfg: {bad!r}")
PY_BUNDLE_B

exec_through_connect "$SID" "$EXEC_TOKEN" "BUNDLE_CHAIN_RESTORE_$RANDOM"
wait_sandbox_state "$SID" running 20 || fail "local checkpoint B with descriptor memory history did not restore"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "cat /home/user/bundle-persist.txt" >"$WORK/bundle-chain-read.out" 2>&1 || true
grep -q "$BUNDLE_PERSIST" "$WORK/bundle-chain-read.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-chain-read.out"; fail "bundle B restore lost A state"; }

BUNDLE_PROMOTE_CALL=$(snapshot_argv_count)
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "bundle C promote pause=$code"; }
assert_snapshot_argv "$BUNDLE_PROMOTE_CALL" \
    checkpoint create --json --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" --snapshot=true \
    || fail "bundle C Pause capture arguments changed"
BUNDLE_PROMOTE_TARGET=$(readlink -f "$BUNDLE_LOCAL")
BUNDLE_ROOT_KEY=$(basename "$BUNDLE_PROMOTE_TARGET" .snapshot)
[[ "$BUNDLE_PROMOTE_TARGET" == *.snapshot && "$BUNDLE_ROOT_KEY" =~ ^[0-9a-f]{64}$ ]] \
    || fail "bundle C target must be a local descriptor: $BUNDLE_PROMOTE_TARGET"
wait_paused_cleanup "$SID" || fail "Bundle C checkpoint cleanup remained pending"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$BUNDLE_PROMOTE_TARGET" >"$WORK/bundle-c.json" || fail "bundle C snapshot.cfg is unreadable"
BUNDLE_LOCAL_PAIR=$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL") || fail "invalid Bundle C capture pair"
python3 - "$WORK/bundle-c.json" "$WORK/bundle-local.json" "$BUNDLE_B_PAIR" "$BUNDLE_LOCAL_PAIR" "$BUNDLE_ROOT_KEY" <<'PY_BUNDLE_LOCAL_C' \
    || fail "local checkpoint C changed its external suffix or capture identity"
import json, sys
current, first = (json.load(open(path)) for path in sys.argv[1:3])
assert (current.get("FromRefs") or []) == (first.get("FromRefs") or []), (current, first)
before, after = (json.loads(raw) for raw in sys.argv[3:5])
assert after[2].split("@runtime:", 1)[0] in {
    f"file://{sys.argv[5]}.snapshot@{scheme}:{sys.argv[5]}" for scheme in ("digest", "hmac")
}, after
assert ".sandbox@" in after[3] and "@manifest:" not in after[3], after
assert before[2].split("@runtime:", 1)[0] != after[2].split("@runtime:", 1)[0] and before[3] != after[3], (before, after)
PY_BUNDLE_LOCAL_C
PYTHONPATH="$SCRIPT_DIR" python3 - "$BUNDLE_PROMOTE_TARGET" "$BUNDLE_B_TARGET" "$BUNDLE_TARGET" <<'PY_BUNDLE_GC'
import json, pathlib, sys
from disk_checkpoint import memory_version, wait_memory_collected
evidence = memory_version(sys.argv[1])
print(json.dumps(wait_memory_collected(pathlib.Path(sys.argv[1]).parent,
      evidence["descriptor"]["memory_id"], sys.argv[2:])))
PY_BUNDLE_GC
BUNDLE_C_PORTABLE_REF=$(MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" publish --quiet \
    --manifest-config "$WORK/manifest.yaml" --mode bundle --to-ref-location "bundle=file://$BUNDLE_PUBLISH_DIR" "$BUNDLE_PROMOTE_TARGET") \
    || fail "publish local checkpoint C to portable Bundle graph"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    --ref-location "bundle=file://$BUNDLE_PUBLISH_DIR" "$BUNDLE_C_PORTABLE_REF" >"$WORK/bundle-c-portable.json" \
    || fail "portable Bundle C is unreadable"
python3 - "$WORK/bundle-c-portable.json" "$WORK/bundle-local.json" "$BUNDLE_PUBLISH_DIR" "$BUNDLE_C_PORTABLE_REF" "$BUNDLE_B_KEY" "$BUNDLE_A_KEY" "$BUNDLE_ROOT_KEY" <<'PY_BUNDLE' \
    || fail "portable Bundle C failed bounded historical memory composition"
import json, pathlib, re, sys, zipfile
current, first = (json.load(open(path)) for path in sys.argv[1:3])
refs, suffix = current.get("FromRefs") or [], first.get("FromRefs") or []
if refs != suffix:
    raise SystemExit(f"C memory refs={refs!r}, want inherited baseline {suffix!r}")
def located_key(ref):
    match = re.fullmatch(r"file://([0-9a-f]{64})\.bundle@manifest:\1@location:bundle", ref) if isinstance(ref, str) else None
    if not match:
        raise SystemExit(f"not a canonical published Bundle selector: {ref!r}")
    return match[1]
# The full root has already been opened by sandbox-ctl info above.
root = located_key(sys.argv[4].split("@runtime:", 1)[0])
if "manifest://" + root in refs:
    raise SystemExit("memory graph references its own root")
if root in sys.argv[5:]:
    raise SystemExit(f"cumulative root did not receive a portable identity: {root}")
for key in (root,):
    with zipfile.ZipFile(pathlib.Path(sys.argv[3]) / (key + ".bundle")) as archive:
        names = set(archive.namelist())
    if "bundle/refs" in names or {name for name in names if name.startswith("manifest/")} != {"manifest/" + key}:
        raise SystemExit("portable C copied full local Snapshots instead of publishing separate single-root memory carriers")
PY_BUNDLE
[ "$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL")" = "$BUNDLE_LOCAL_PAIR" ] \
    || fail "portable Bundle C publication changed the retained local pair"
[ -e "$BUNDLE_PROMOTE_TARGET" ] || fail "portable publication removed retained local C"
E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" \
    --keep-source --json --socket "$WORK/node-ctl.socket" >"$WORK/bundle-publish.json" \
    || fail "bundle keep-source export failed"
BUNDLE_TOKEN=$(json_field "$WORK/bundle-publish.json" result)
case "$BUNDLE_TOKEN" in kmt1.*) ;; *) fail "bundle export returned a non-KMT result" ;; esac
# After paused cleanup, keep-source retains the resume pair and local checkpoint
# (#336). Publication materializes an ordinary portable graph, whose new identity
# comes from the public export report.
[ "$(checkpoint_pair "$SID" snapshot "$BUNDLE_LOCAL")" = "$BUNDLE_LOCAL_PAIR" ] \
    || fail "Bundle keep-source export rewrote the S/E pair"
[ -e "$CHECKPOINT_ROOT/$SID/checkpoint" ] || fail "bundle keep-source export removed the retained checkpoint"
BUNDLE_REMOTE_REF=$(json_field "$WORK/bundle-publish.json" snapshotRef)
[[ "$BUNDLE_REMOTE_REF" == manifest://* && "${BUNDLE_REMOTE_REF%%@runtime:*}" != "manifest://$BUNDLE_ROOT_KEY" ]] \
    || fail "Bundle publication did not return a new portable Snapshot identity"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$BUNDLE_REMOTE_REF" >"$WORK/bundle-remote.json" \
    || fail "published Bundle root $BUNDLE_REMOTE_REF is unreadable from Store"
python3 - "$WORK/bundle-remote.json" "$WORK/bundle-local.json" "$BUNDLE_REMOTE_REF" "$BUNDLE_A_KEY" "$BUNDLE_B_KEY" "$BUNDLE_ROOT_KEY" <<'PY_BUNDLE_STORE' \
    || fail "Store publication changed the bounded portable memory graph"
import json, re, sys
current, first = (json.load(open(path)) for path in sys.argv[1:3])
refs, suffix = current.get("FromRefs") or [], first.get("FromRefs") or []
assert refs == suffix, (refs, suffix)
assert all(isinstance(ref, str) and re.fullmatch(r"manifest://[0-9a-f]{64}", ref) for ref in refs), refs
assert sys.argv[3].split("@runtime:", 1)[0] not in refs, refs
assert sys.argv[3].split("@runtime:", 1)[0].removeprefix("manifest://") not in sys.argv[4:], sys.argv[3]
PY_BUNDLE_STORE
exec_through_connect "$SID" "$EXEC_TOKEN" "BUNDLE_LOCAL_RESUME_$RANDOM"
wait_sandbox_state "$SID" running 20 || fail "retained Bundle C did not resume from its local checkpoint"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "cat /home/user/bundle-persist.txt" >"$WORK/bundle-store-read.out" 2>&1 || true
grep -q "$BUNDLE_PERSIST" "$WORK/bundle-store-read.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-store-read.out"; fail "local checkpoint C resume lost A state"; }

E_BUNDLE_EXPORT_CALL=$(export_argv_count)
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{"memory":false}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "Bundle Sandbox E pause=$code"; }
assert_export_argv "$E_BUNDLE_EXPORT_CALL" \
    checkpoint create --json --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" --snapshot=false \
    || fail "Pause(memory=false) did not create a disk checkpoint"
E_BUNDLE_LOCAL="$CHECKPOINT_ROOT/$SID/checkpoint/$SID.sandbox"
[ -L "$E_BUNDLE_LOCAL" ] || fail "Bundle Sandbox E did not retain $E_BUNDLE_LOCAL symlink"
E_BUNDLE_TARGET=$(readlink -f "$E_BUNDLE_LOCAL")
# Disk capture retains a metadata-only descriptor even when checkpoint.mode is
# bundle. The mode applies to new payloads created during publication.
case "$E_BUNDLE_TARGET" in *.sandbox) ;; *) fail "disk checkpoint target is not .sandbox: $E_BUNDLE_TARGET" ;; esac
python3 "$SCRIPT_DIR/disk_checkpoint.py" metadata "$WORK/lib/node-ctl.db" "$SID" \
    >"$WORK/bundle-e-checkpoint.json" \
    || fail "bundle-mode disk checkpoint did not retain a metadata-only descriptor"
E_BUNDLE_PAIR=$(checkpoint_pair "$SID" sandbox "$E_BUNDLE_LOCAL") || fail "invalid E-only Bundle capture"
E_BUNDLE_RUNTIME_REF=$(checkpoint_runtime_ref "$E_BUNDLE_PAIR" "$CHECKPOINT_ROOT/$SID/checkpoint")
E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" \
    --keep-source --json --socket "$WORK/node-ctl.socket" >"$WORK/bundle-e-publish.json" \
    || fail "Bundle Sandbox E publish failed"
E_BUNDLE_TOKEN=$(json_field "$WORK/bundle-e-publish.json" result)
case "$E_BUNDLE_TOKEN" in kmt1.*) ;; *) fail "Bundle Sandbox E export returned a non-KMT result" ;; esac
# keep-source leaves the paused E row pointing at its retained disk checkpoint
# (#336); the public report identifies the ordinary portable E.
[ "$(checkpoint_pair "$SID" sandbox "$E_BUNDLE_LOCAL")" = "$E_BUNDLE_PAIR" ] \
    || fail "Bundle Sandbox E keep-source export rewrote the source"
[ -L "$E_BUNDLE_LOCAL" ] || fail "Bundle Sandbox E keep-source export removed the retained local symlink"
[ -e "$CHECKPOINT_ROOT/$SID/checkpoint" ] || fail "Bundle Sandbox E keep-source export removed the retained local directory"
E_BUNDLE_REMOTE_REF=$(json_field "$WORK/bundle-e-publish.json" sandboxRef)
[[ "$E_BUNDLE_REMOTE_REF" == manifest://* && "$E_BUNDLE_REMOTE_REF" != "manifest://$(basename "$E_BUNDLE_TARGET" .sandbox)" ]] \
    || fail "Bundle publication did not return a new portable Sandbox identity"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$E_BUNDLE_REMOTE_REF" >"$WORK/bundle-e-remote.json" \
    || fail "published Bundle E root is unreadable from Store"
E_BUNDLE_RUN_CALL=$(run_argv_count)
exec_through_connect "$SID" "$EXEC_TOKEN" "BUNDLE_E_WAKE_$RANDOM"
wait_sandbox_state "$SID" running 1200 || fail "retained Bundle Sandbox E did not cold Wake"
assert_run_source_mode "$E_BUNDLE_RUN_CALL" "$SID" from \
    || fail "Bundle Sandbox E Wake did not execute run --from"
assert_run_option_value "$E_BUNDLE_RUN_CALL" "$SID" "--from" "$E_BUNDLE_RUNTIME_REF" \
    || fail "Bundle Sandbox E Wake did not select the retained local checkpoint"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "cat /home/user/bundle-persist.txt" >"$WORK/bundle-e-read.out" 2>&1 || true
grep -q "$BUNDLE_PERSIST" "$WORK/bundle-e-read.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-e-read.out"; fail "retained Bundle Sandbox E lost disk state"; }
# Re-capture after the retained-local Wake, then move through the real CLI.
# Success accepts deletion; wait for the durable completion condition before
# reusing this node-local ID for KMT import.
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{"memory":false}')
[ "$code" = "204" ] || { cat "$WORK/resp.body"; fail "Bundle E pause before move=$code"; }
E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" --json \
    --socket "$WORK/node-ctl.socket" >"$WORK/bundle-e-move.json" \
    || fail "Bundle E move export failed"
E_BUNDLE_TOKEN=$(json_field "$WORK/bundle-e-move.json" result)
E_BUNDLE_REMOTE_REF=$(json_field "$WORK/bundle-e-move.json" sandboxRef)
case "$E_BUNDLE_TOKEN" in kmt1.*) ;; *) fail "Bundle E move returned a non-KMT result" ;; esac
wait_sandbox_state "$SID" missing 120 || fail "Bundle E move finalizer retained durable row"
[ ! -e "$EXECUTE_RUN_ROOT/sandboxes/$SID" ] || fail "Bundle E move retained RunDir"
[ ! -e "$WORK/lib/sandboxes/$SID" ] || fail "Bundle E move retained BaseDir/checkpoint"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$E_BUNDLE_REMOTE_REF" >"$WORK/bundle-e-moved-remote.json" \
    || fail "Bundle E move removed its published artifact"
unset EXEC_TOKEN
echo "==> KMT import of published Bundle E -> cold restore from the manifest Store"
E_KMT_RUN_CALL=$(run_argv_count)
code=$(curl -sS --noproxy '*' --max-time 30 -o "$WORK/resp.body" -w '%{http_code}' \
    -X POST -H "Host: api.$DOMAIN" -H "X-API-KEY: $AK" \
    -H "X-Kuasar-Migration-Token: $E_BUNDLE_TOKEN" \
    -H 'Content-Type: application/json' --data '{"timeout":119}' \
    "http://127.0.0.1:$PORT/sandboxes/$SID/connect")
[ "$code" = "200" ] || { cat "$WORK/resp.body"; fail "Bundle E KMT Connect=$code (want 200)"; }
ENVD_TOKEN=$(json_field "$WORK/resp.body" envdAccessToken)
E_KMT_EXEC_TOKEN="$(issue_exec_session "$SID" "$AK")" || fail "issue exec capability for imported Bundle E"
rm -f "$WORK/exec-session.secret"
exec_through_connect "$SID" "$E_KMT_EXEC_TOKEN" "BUNDLE_E_KMT_$RANDOM"
wait_sandbox_state "$SID" running 1200 || fail "imported Bundle E did not cold restore from the Store"
assert_run_source_mode "$E_KMT_RUN_CALL" "$SID" from \
    || fail "imported Bundle E did not execute run --from"
assert_run_option_value "$E_KMT_RUN_CALL" "$SID" "--from" "$E_BUNDLE_REMOTE_REF" \
    || fail "imported Bundle E did not select the published Store root"
python3 "$WORK/envd_exec.py" "$ENVD_SOCK" "$ENVD_TOKEN" \
    "cat /home/user/bundle-persist.txt" >"$WORK/bundle-e-kmt-read.out" 2>&1 || true
grep -q "$BUNDLE_PERSIST" "$WORK/bundle-e-kmt-read.out" \
    || { sed 's/^/  guest| /' "$WORK/bundle-e-kmt-read.out"; fail "Store-only Bundle E restore lost disk state"; }
code=$(req DELETE "/sandboxes/$SID" "$AK"); [ "$code" = "204" ] || fail "kill imported Bundle E=$code"
wait_sandbox_state "$SID" missing 120 || fail "imported Bundle E delete finalizer retained durable row"
unset E_KMT_EXEC_TOKEN

# Import leaves a portable paused source. Even an older local checkpoint under
# its owned BaseDir must be removed by a later template move.
PORTABLE_MOVE_SID=$(E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" import-sandbox "$E_BUNDLE_TOKEN" \
    --socket "$WORK/node-ctl.socket") || fail "portable move fixture import failed"
[ "$PORTABLE_MOVE_SID" = "$SID" ] || fail "portable move import changed the node-local ID"
mkdir -p "$CHECKPOINT_ROOT/$SID/checkpoint"
printf '%s\n' 'isolated stale checkpoint fixture' >"$CHECKPOINT_ROOT/$SID/checkpoint/stale"
E2B_API_KEY="$AK" "$ORCH_BIN_DIR/node-ctl" export-sandbox "$SID" --to-template --json \
    --socket "$WORK/node-ctl.socket" >"$WORK/portable-e-move.json" \
    || fail "portable E template move failed"
[ "$(json_field "$WORK/portable-e-move.json" sandboxRef)" = "$E_BUNDLE_REMOTE_REF" ] \
    || fail "portable E move changed the published root"
wait_sandbox_state "$SID" missing 120 || fail "portable E move finalizer retained durable row"
[ ! -e "$EXECUTE_RUN_ROOT/sandboxes/$SID" ] || fail "portable E move retained RunDir"
[ ! -e "$WORK/lib/sandboxes/$SID" ] || fail "portable E move retained stale BaseDir/checkpoint"
MANIFEST_KEY="$MK" "$BIN/sandbox-ctl" info --json --manifest-config "$WORK/manifest.yaml" \
    "$E_BUNDLE_REMOTE_REF" >"$WORK/portable-e-moved-remote.json" \
    || fail "portable E move removed shared published output"
echo "==> PASS: local S history, bounded Bundle delivery, E capture, retained-local Wake and cold Store restore via KMT"
echo "PASS orchestrator.snapshot.sh"
