#!/usr/bin/env bash
# e2e-requires: ["bpf-map","bpf-tc","cgroup-v2","docker","kvm","netns","systemd","tun","userfaultfd"]
set -euo pipefail
. "${E2E_LIB:?}/orchestrator/execute_env.sh"
# This maintained case exercises generated disks without using the raw files
# prepared by the common fixture for other cases.
rm -f -- "$OVL" "$BLD"
OVL='mkfs://ext4?size=1GiB'
BLD='mkfs://ext4?size=2GiB'
write_workspace_config() {
write_orchestrator_config unset static "${1:-local}"
python3 - "$WORK/config.yaml" <<'PY'
from pathlib import Path
import sys
path = Path(sys.argv[1])
text = path.read_text()
assert text.count("overlay_diff_template: ") == 1
path.write_text(text.replace("overlay_diff_template: ",
    'workspace_diff_template: "mkfs://ext4?size=1GiB", overlay_diff_template: '))
PY
}
# Exercise automatic Live pre-receive under a Bundle delivery policy.
write_workspace_config bundle
live_unit="$UNIT_DIR/sandbox-live-publish@.service"
execute_state_path_absent "$live_unit" || fail "refusing to replace an existing Live publisher template"
OURS+=("$live_unit")
live_addr="127.0.0.1:$(free_port)"
cat >>"$WORK/config.yaml" <<EOF
  migration_v2: true
  live_listen:
    enabled: true
    addr: "$live_addr"
    advertised_addr: "$live_addr"
    handshake_timeout: 20s
EOF
start_orchestrator "$WORK/orch.log"
wait_mmds_listener
"$BIN/node-ctl" manifest-key add --socket "$WORK/node-ctl.socket" "$MK" >/dev/null
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$WORK/workspace.image" --no-progress
ROOT=$(MANIFEST_KEY="$MK" "$BIN/manifest-ctl" store --manifest-config "$WORK/manifest.yaml" --no-progress "$WORK/workspace.image")
[[ "$ROOT" =~ ^[[:xdigit:]]{64}$ ]] || fail "invalid image root"
export WORKSPACE_IMAGE_ROOT="$ROOT" E2B_API_KEY="$AK" NODE_CTL_SOCKET="$WORK/node-ctl.socket" BUILDER_CPU
export WORKSPACE_MANIFEST_CONFIG="$WORK/manifest.yaml" MANIFEST_KEY="$MK"
export LIVE_TAPFD_SOCKET="$TAPFD_SOCKET"
LIVE_SANDBOX_ROOT="$CHECKPOINT_ROOT" WORKSPACE_TEST_LIVE=1 python3 "$SCRIPT_DIR/workspace_handoff.py" "$PORT" "$DOMAIN" "$BIN" "$PROXY_PORT" "$CASE_OUT"
stop_orchestrator
write_orchestrator_config unset static
start_orchestrator "$WORK/orch-fixed-slot.log"
wait_mmds_listener
WORKSPACE_DEFAULT_TEST=fixed-slot python3 "$SCRIPT_DIR/workspace_handoff.py" "$PORT" "$DOMAIN" "$BIN" "$PROXY_PORT" "$CASE_OUT"
stop_orchestrator
for mode in local bundle; do
    write_workspace_config "$mode"
    WORKSPACE_PUBLISHED="$WORK/workspace-published-$mode"
    if [ -n "${WORKSPACE_SHARED_PARENT:-}" ]; then
        [ "$(stat -f -c %T "$WORKSPACE_SHARED_PARENT")" = nfs ] || fail "Workspace shared target must be an actual NFS mount"
        WORKSPACE_PUBLISHED="$WORKSPACE_SHARED_PARENT/$RUN_KEY-$mode"
    fi
    cat >> "$WORK/config.yaml" <<EOF
  remote: { ref_location_parent: "file://$WORKSPACE_PUBLISHED" }
EOF
    start_orchestrator "$WORK/orch-workspace-$mode.log"
    wait_mmds_listener
    # Both new checkpoint disk encodings must preserve the first publication's
    # parents across a second handoff and actual guest reads after source deletion.
    WORKSPACE_DEFAULT_TEST=named-handoff WORKSPACE_NAMED_PARENT="$WORKSPACE_PUBLISHED" \
        WORKSPACE_EXPECT_MODE="$mode" WORKSPACE_MANIFEST_CONFIG="$WORK/manifest.yaml" MANIFEST_KEY="$MK" \
        python3 "$SCRIPT_DIR/workspace_handoff.py" "$PORT" "$DOMAIN" "$BIN" "$PROXY_PORT" "$CASE_OUT"
    stop_orchestrator
done
echo "PASS orchestrator.workspace.sh"
