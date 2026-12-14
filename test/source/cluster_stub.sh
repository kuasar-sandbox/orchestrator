#!/usr/bin/env bash
set -euo pipefail

# Every probe targets this test's local services. Preserve caller exclusions
# while keeping Python urllib and other subprocesses off outbound proxies.
export NO_PROXY="${NO_PROXY:+${NO_PROXY},}${no_proxy:+${no_proxy},}127.0.0.1,localhost,::1"
export no_proxy="$NO_PROXY"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
NODES_EXPLICIT="${NODES+x}"
SCALERS_EXPLICIT="${SCALERS+x}"
BIN="${BIN:-$ROOT/bin/$(uname -m)}"
CLUSTER_CTL="${CLUSTER_CTL:-$BIN/run-cluster-ctl}"
COMMON_BIN="${CLUSTER_STUB_COMMON_BIN:-$BIN}"
NODE_STUB_CTL="${NODE_STUB_CTL:-$COMMON_BIN/node-stub-ctl}"
E2B_KEY_CTL="${E2B_KEY_CTL:-$COMMON_BIN/e2b-key-ctl}"
DOMAIN="${DOMAIN:-cluster.stub.local}"
GROUP="${GROUP:-/e2e/stub/group}"
NODES="${NODES:-4}"
SCALERS="${SCALERS:-1}"
CLUSTER_STUB_BACKEND="${CLUSTER_STUB_BACKEND:-foundationdb}"

step() {
    echo "==> $*" >&2
}

fail() {
    echo "==> FAIL: $*" >&2
    if [ -n "${WORK:-}" ] && [ -d "$WORK" ]; then
        if [ -n "${ADMIN:-}" ]; then
            curl -sS --noproxy '*' --max-time 2 "$ADMIN/v1/commands" >"$WORK/admin-commands.json" 2>/dev/null || true
            curl -sS --noproxy '*' --max-time 2 "$ADMIN/v1/events" >"$WORK/admin-events.json" 2>/dev/null || true
            curl -sS --noproxy '*' --max-time 2 "$ADMIN/v1/nodes" >"$WORK/admin-nodes.json" 2>/dev/null || true
            curl -sS --noproxy '*' --max-time 2 "$ADMIN/v1/data-hits" >"$WORK/admin-data-hits.json" 2>/dev/null || true
        fi
        # Responses and observations can contain live test capabilities. Keep
        # their bytes inside this private run directory, never in CI stdout.
        for f in "$WORK"/*.body "$WORK"/*.json "$WORK"/*.log; do
            [ -f "$f" ] || continue
            printf 'diagnostic %s: %s bytes (contents withheld)\n' \
                "${f##*/}" "$(stat -c %s -- "$f")" >&2
        done
        echo 'Use CLUSTER_STUB_KEEP_WORK=1 to retain private diagnostics; do not upload raw files.' >&2
    fi
    exit 1
}

# These visibility/cleanup assertions need the entire authenticated route list,
# including later pages after a short or empty filtered page.
list_registry_routes() {
    local port="$1" output="$2" absent_sid="${3:-}"
    python3 - "$port" "$GROUP" "$output" "$absent_sid" <<'PY_LIST_ROUTES'
import json, os, sys, time, urllib.parse, urllib.request
port, group, out, absent = sys.argv[1:]
base = "http://127.0.0.1:%s/route-link/v2/list" % port
def list_all():
    rows, token = [], ""
    while True:
        query = {"group": group}
        if token:
            query["nextToken"] = token
        request = urllib.request.Request(base + "?" + urllib.parse.urlencode(query),
                                         headers={"X-API-KEY": os.environ["E2B_API_KEY"]})
        with urllib.request.urlopen(request, timeout=2) as response:
            page = json.load(response)
            if not isinstance(page, list):
                raise ValueError("route list response must be an array")
            rows.extend(page)
            token = response.headers.get("x-next-token", "")
        if not token:
            return rows
for _ in range(100 if absent else 1):
    rows = list_all()
    with open(out, "w") as output:
        json.dump(rows, output)
    if not absent or all(row.get("sandboxID") != absent for row in rows):
        sys.exit(0)
    time.sleep(0.1)
raise SystemExit("route list still contains the rebooted sandbox")
PY_LIST_ROUTES
}

build_cluster_stub_binaries() {
    # The pure CLI serves both SQLite and PostgreSQL; select it even when this
    # invocation consumes a complete binary set built by its source-gate parent.
    if [ "$CLUSTER_STUB_BACKEND" != foundationdb ]; then
        CLUSTER_CTL="$BIN/cluster-ctl-pure"
    fi
    case "${CLUSTER_STUB_PREBUILT:-0}" in
    0) ;;
    1)
        [ -x "$CLUSTER_CTL" ] || fail "missing prebuilt cluster-ctl at $CLUSTER_CTL"
        [ -x "$NODE_STUB_CTL" ] || fail "missing prebuilt node-stub-ctl at $NODE_STUB_CTL"
        [ -x "$E2B_KEY_CTL" ] || fail "missing prebuilt e2b-key-ctl at $E2B_KEY_CTL"
        if [ "$CLUSTER_STUB_BACKEND" = foundationdb ]; then
            python3 "$ROOT/scripts/cluster-native.py" validate --arch "$(uname -m)" \
                --root "$BIN/cluster-runtime" || fail "invalid prebuilt FoundationDB runtime closure"
        fi
        return
        ;;
    *) fail "CLUSTER_STUB_PREBUILT must be 0 or 1" ;;
    esac
    # These two executables have identical inputs/flags for every backend.
    # The source gate supplies its fresh native bundle; never rebuild silently
    # when explicitly requested common binaries are absent.
    if [ -n "${CLUSTER_STUB_COMMON_BIN:-}" ]; then
        [ -x "$NODE_STUB_CTL" ] || fail "missing common node-stub-ctl at $NODE_STUB_CTL"
        [ -x "$E2B_KEY_CTL" ] || fail "missing common e2b-key-ctl at $E2B_KEY_CTL"
    fi
    step "building cluster stub binaries: backend=$CLUSTER_STUB_BACKEND arch=$(uname -m) flags=-trimpath"
    command -v go >/dev/null 2>&1 || fail "go not on PATH"
    mkdir -p "$BIN"
    if [ "$CLUSTER_STUB_BACKEND" = foundationdb ]; then
        (cd "$ROOT" && python3 scripts/cluster-native.py build --arch "$(uname -m)" --output "$BIN" --go "$(command -v go)" -- -trimpath)
    else
        (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$BIN/cluster-ctl-pure" ./cmd/cluster-ctl)
        CLUSTER_CTL="$BIN/cluster-ctl-pure"
    fi
    if [ -z "${CLUSTER_STUB_COMMON_BIN:-}" ]; then
        (cd "$ROOT" && go build -trimpath -o "$NODE_STUB_CTL" ./cmd/node-stub-ctl)
        (cd "$ROOT" && go build -trimpath -o "$E2B_KEY_CTL" ./cmd/e2b-key-ctl)
    fi
    go version
    if [ "$CLUSTER_STUB_BACKEND" = foundationdb ]; then
        sha256sum "$BIN/cluster-runtime/bin/cluster-ctl" "$BIN/cluster-runtime/bin/run-cluster-ctl"
    else
        sha256sum "$CLUSTER_CTL"
    fi
    sha256sum "$NODE_STUB_CTL" "$E2B_KEY_CTL"
}

# Each case uses a private metadata namespace in the selected real backend.
# SQLite runs the supported single-Registry topology only. PostgreSQL's DSN is
# passed through the environment and is never printed or written into YAML.
case "$CLUSTER_STUB_BACKEND" in
foundationdb) ;;
postgres)
    if [ "${CLUSTER_STUB_BUILD_ONLY:-0}" != 1 ]; then
        [ -n "${STORAGE_TEST_POSTGRES_DSN:-}" ] || fail "STORAGE_TEST_POSTGRES_DSN is required"
    fi
    ;;
sqlite) ;;
*) fail "unknown CLUSTER_STUB_BACKEND" ;;
esac
# Build-only does not create a database or a case namespace. The required source
# gate owns a fresh directory for each compiler mode and never persists it.
case "${CLUSTER_STUB_BUILD_ONLY:-0}" in
0) ;;
1) build_cluster_stub_binaries; exit 0 ;;
*) fail "CLUSTER_STUB_BUILD_ONLY must be 0 or 1" ;;
esac
if [ "$CLUSTER_STUB_BACKEND" = foundationdb ] && [ -z "${FDB_CLUSTER_FILE:-}" ]; then
    exec python3 "$ROOT/scripts/with-test-fdb.py" -- bash "$0"
fi
if [ "$CLUSTER_STUB_BACKEND" = foundationdb ]; then
    [ -f "$FDB_CLUSTER_FILE" ] || fail "FDB_CLUSTER_FILE is not a readable test cluster file"
fi

if [ -z "${CLUSTER_STUB_CASE:-}" ]; then
    build_cluster_stub_binaries
    cases="registry-n1:1:1 registry-n3:3:1 registry-redirect:3:1 registry-placer-ha:3:2 registry-joint:4:1 registry-owner-failover:2:1"
    if [ "$CLUSTER_STUB_BACKEND" = sqlite ]; then cases="registry-n1:1:1"; fi
    for spec in $cases; do
        CLUSTER_STUB_CASE="${spec%%:*}"
        rest="${spec#*:}"
        REGISTRIES="${rest%%:*}"
        SCALERS="${rest##*:}"
        step "running case $CLUSTER_STUB_CASE (registries=$REGISTRIES placers=$SCALERS)"
        BIN="$BIN" CLUSTER_CTL="$CLUSTER_CTL" NODE_STUB_CTL="$NODE_STUB_CTL" E2B_KEY_CTL="$E2B_KEY_CTL" \
            CLUSTER_STUB_PREBUILT=1 CLUSTER_STUB_CASE="$CLUSTER_STUB_CASE" \
            REGISTRIES="$REGISTRIES" SCALERS="$SCALERS" bash "$0"
    done
    exit 0
fi

command -v python3 >/dev/null 2>&1 || fail "python3 not on PATH"
command -v curl >/dev/null 2>&1 || fail "curl not on PATH"
build_cluster_stub_binaries
[ -x "$CLUSTER_CTL" ] || fail "missing cluster-ctl at $CLUSTER_CTL"
[ -x "$NODE_STUB_CTL" ] || fail "missing node-stub-ctl at $NODE_STUB_CTL"
[ -x "$E2B_KEY_CTL" ] || fail "missing e2b-key-ctl at $E2B_KEY_CTL"
REGISTRIES="${REGISTRIES:-1}"
SCALERS="${SCALERS:-1}"
if [ "$CLUSTER_STUB_BACKEND" = sqlite ] && [ "$REGISTRIES" != 1 ]; then
    fail "SQLite supports only a single Registry"
fi
if [ "$CLUSTER_STUB_CASE" = "registry-redirect" ] && [ -z "$NODES_EXPLICIT" ]; then
    NODES=10
fi
if [ "$CLUSTER_STUB_CASE" = "registry-placer-ha" ] && [ -z "$SCALERS_EXPLICIT" ]; then
    SCALERS=2
fi
step "cluster stub e2e: case=$CLUSTER_STUB_CASE registries=$REGISTRIES placers=$SCALERS using BIN=$BIN"

free_port() {
    python3 <<'PY'
import socket, sys
try:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
    s.close()
except PermissionError:
    sys.exit(2)
PY
}

ALLOCATED_PORTS=()

alloc_port() {
    local var="$1"
    local name="$2"
    local port
    for _ in $(seq 1 100); do
        if ! port="$(free_port)"; then
            fail "cannot allocate local TCP port for $name"
        fi
        local used=0
        for existing in "${ALLOCATED_PORTS[@]:-}"; do
            if [ "$existing" = "$port" ]; then
                used=1
                break
            fi
        done
        if [ "$used" = "0" ]; then
            ALLOCATED_PORTS+=("$port")
            printf -v "$var" '%s' "$port"
            return
        fi
    done
    fail "could not allocate a unique local TCP port for $name"
}

wait_tcp() {
    local port="$1" name="$2"
    for _ in $(seq 1 100); do
        if python3 - "$port" <<'PY' >/dev/null 2>&1
import socket,sys
s=socket.socket()
s.settimeout(0.2)
s.connect(("127.0.0.1", int(sys.argv[1])))
s.close()
PY
        then
            return 0
        fi
        sleep 0.05
    done
    fail "$name did not open port $port"
}

wait_http() {
    local url="$1" name="$2"
    for _ in $(seq 1 100); do
        if curl -fsS --noproxy '*' --max-time 1 -o /dev/null "$url" 2>/dev/null; then
            return 0
        fi
        sleep 0.05
    done
    fail "$name did not become healthy at $url"
}

http_code() {
    local out="$1"; shift
    curl -sS --noproxy '*' --max-time 20 -o "$out" -w '%{http_code}' "$@"
}

retry_code() {
    local want="$1" out="$2"; shift 2
    local code="000"
    for _ in $(seq 1 "${CLUSTER_STUB_RETRY_LIMIT:-120}"); do
        code="$(http_code "$out" "$@" 2>/dev/null || echo 000)"
        if [ "$code" = "$want" ]; then
            echo "$code"
            return 0
        fi
        sleep 0.1
    done
    echo "$code"
    return 1
}

create_sandbox() {
    local route_key="$1" out="$2"
    retry_code 201 "$out" -X POST \
        -H "Host: api.$DOMAIN" \
        -H "X-Kuasar-Sandbox-Group: $GROUP" \
        -H "X-Kuasar-Route-Key: $route_key" \
        -H "X-API-KEY: $API_KEY" \
        -H "Content-Type: application/json" \
        --data '{}' \
        "http://127.0.0.1:$ROUTER_PORT/sandboxes"
}

sandbox_credentials() {
    local response="$1" expected_route_key="$2"
    python3 - "$response" "$expected_route_key" <<'PY'
import json, sys
response, expected_route_key = sys.argv[1:]
created = json.load(open(response))
assert created.get("routeKey") == expected_route_key, "stub assertion failed: created.get(\"routeKey\") == expected_route_key"
sid = created.get("sandboxID")
envd = created.get("envdAccessToken")
traffic = created.get("trafficAccessToken")
forward = created.get("forwardAccessToken")
assert all(isinstance(value, str) and value for value in (sid, envd, traffic, forward)), "stub assertion failed: all(isinstance(value, str) and value for value in (sid, envd, traffic, forward))"
print("\t".join((sid, envd)))
PY
}

# Keep the caller's build umask: only run-owned diagnostics need this mask.
umask 077
WORK="$(mktemp -d)"
step "work dir: $WORK"
PIDS=()
cleanup() {
    for ((i=${#PIDS[@]}-1; i>=0; i--)); do
        pid="${PIDS[$i]}"
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    if [ "${CLUSTER_STUB_KEEP_WORK:-0}" = "1" ]; then
        step "keeping work dir: $WORK"
    else
        rm -rf "$WORK"
    fi
}
trap cleanup EXIT

CONTROL_PORTS=()
for i in $(seq 1 "$REGISTRIES"); do
    alloc_port REGISTRY_PORT "registry-$i"
    CONTROL_PORTS+=("$REGISTRY_PORT")
done
CONTROL_PORT="${CONTROL_PORTS[0]}"
SCALER_PORTS=()
for i in $(seq 1 "$SCALERS"); do
    alloc_port SCALER_PORT "placer-$i"
    SCALER_PORTS+=("$SCALER_PORT")
done
alloc_port ROUTER_PORT router
alloc_port ADMIN_PORT node-stub-admin
alloc_port API_PORT node-stub-api
alloc_port DATA_PORT node-stub-data

MANIFEST_KEY="$("$E2B_KEY_CTL" gen-key)"
API_SECRET="$("$E2B_KEY_CTL" derive-api-secret "$MANIFEST_KEY")"
API_KEY="$("$E2B_KEY_CTL" gen-apikey "$API_SECRET")"
export E2B_API_KEY="$API_KEY"

OWNER_COUNT="$REGISTRIES"
ROUTE_OWNER_COUNT="$OWNER_COUNT"
NODE_OWNER_COUNT="$OWNER_COUNT"
SCALE_OWNER_COUNT="$OWNER_COUNT"
NODE_LIST_OWNER_COUNT="$OWNER_COUNT"
ACTIVE_IDS=()
NEXT_IDS=()
if [ "$CLUSTER_STUB_CASE" = "registry-joint" ]; then
    OWNER_COUNT=3
    ROUTE_OWNER_COUNT=3
    NODE_OWNER_COUNT=3
    SCALE_OWNER_COUNT=3
    NODE_LIST_OWNER_COUNT=3
    ACTIVE_IDS=(1 2 3)
    NEXT_IDS=(2 3 4)
else
    for i in $(seq 1 "$REGISTRIES"); do
        ACTIVE_IDS+=("$i")
    done
fi
if [ "$CLUSTER_STUB_CASE" = "registry-redirect" ]; then
    NODE_OWNER_COUNT=1
fi

ACTIVE_MEMBERS_YAML=""
for i in "${ACTIVE_IDS[@]}"; do
    port="${CONTROL_PORTS[$((i-1))]}"
    ACTIVE_MEMBERS_YAML="$ACTIVE_MEMBERS_YAML        - { id: registry-$i, advertise: \"http://127.0.0.1:$port\", node_advertise: \"127.0.0.1:$port\" }
"
done
NEXT_LINE=""
NEXT_MEMBERS_BLOCK=""
if [ "${#NEXT_IDS[@]}" -gt 0 ]; then
    NEXT_LINE="  next: 2
"
    NEXT_MEMBERS_YAML=""
    for i in "${NEXT_IDS[@]}"; do
        port="${CONTROL_PORTS[$((i-1))]}"
        NEXT_MEMBERS_YAML="$NEXT_MEMBERS_YAML        - { id: registry-$i, advertise: \"http://127.0.0.1:$port\", node_advertise: \"127.0.0.1:$port\" }
"
    done
    NEXT_MEMBERS_BLOCK="    - version: 2
      members:
$NEXT_MEMBERS_YAML"
fi

case "$CLUSTER_STUB_BACKEND" in
foundationdb)
    STORAGE_YAML="foundationdb:
  cluster_file: \"$FDB_CLUSTER_FILE\"
  prefix: \"cluster-stub/${WORK##*/}/\""
    ;;
postgres)
    STORAGE_YAML="storage:
  backend: postgres
  postgres_dsn_env: STORAGE_TEST_POSTGRES_DSN
  namespace: \"cluster-stub/${WORK##*/}/\""
    ;;
sqlite)
    STORAGE_YAML="storage:
  backend: sqlite
  sqlite_path: \"$WORK/registry.db\"
  namespace: \"cluster-stub/${WORK##*/}/\""
    ;;
esac

for i in $(seq 1 "$REGISTRIES"); do
    port="${CONTROL_PORTS[$((i-1))]}"
    cat >"$WORK/registry-$i.yaml" <<EOF
member:
  id: registry-$i
  listen: "127.0.0.1:$port"
$STORAGE_YAML
placement:
  candidates: 2
  zone_admit_max: "yellow"
membership:
  active: 1
${NEXT_LINE}  versions:
    - version: 1
      members:
$ACTIVE_MEMBERS_YAML$NEXT_MEMBERS_BLOCK
  owners:
    route_link: $ROUTE_OWNER_COUNT
    node_link: $NODE_OWNER_COUNT
    placer_link: $SCALE_OWNER_COUNT
    node_list: $NODE_LIST_OWNER_COUNT
node_link:
  heartbeat_interval: "500ms"
  node_dead_after: "3s"
route_link:
  park_timeout: "5s"
EOF
done

cat >"$WORK/router.yaml" <<EOF
domain: "$DOMAIN"
registry:
  bootstrap: "127.0.0.1:$CONTROL_PORT"
ingress:
  listen: "127.0.0.1:$ROUTER_PORT"
auth:
  data_plane: "off"
  cache_ttl: "500ms"
EOF

for i in $(seq 1 "$SCALERS"); do
    port="${SCALER_PORTS[$((i-1))]}"
    cat >"$WORK/placer-$i.yaml" <<EOF
placer:
  id: placer-$i
  listen: "127.0.0.1:$port"
  advertise: "http://127.0.0.1:$port"
  memberlist_label: "placer.default"
registry:
  bootstrap: "127.0.0.1:$CONTROL_PORT"
import_groups:
  - source_id: stub-file-source
    source_type: file
    path: "$WORK/groups"
placement:
  import_refresh_interval: "2s"
EOF
done

mkdir -p "$WORK/groups"
cat >"$WORK/groups/group.json" <<EOF
{"group":"$GROUP","manifest_key":"$MANIFEST_KEY","api_secret":"$API_SECRET","template_ref":"e2b-snp-bWFuaWZlc3Q6Ly9hYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFh","node_selectors":[{"pool":"stub"}],"sandbox_config":{"stub.create_delay_ms":"15","stub.http_status":"204"}}
EOF

REGISTRY_PIDS=()
for i in $(seq 1 "$REGISTRIES"); do
    port="${CONTROL_PORTS[$((i-1))]}"
    "$CLUSTER_CTL" registry --config "$WORK/registry-$i.yaml" >"$WORK/registry-$i.log" 2>&1 &
    pid="$!"
    PIDS+=("$pid")
    REGISTRY_PIDS+=("$pid")
    step "starting registry-$i"
    wait_tcp "$port" "registry-$i control"
done

step "checking registry membership endpoints"
for port in "${CONTROL_PORTS[@]}"; do
    python3 - "http://127.0.0.1:$port" "$REGISTRIES" <<'PY' || fail "membership endpoint failed on $port"
import json, sys, urllib.request
base = sys.argv[1]
want = int(sys.argv[2])
m = json.load(urllib.request.urlopen(base + "/cluster/membership", timeout=2))
active = m.get("active", m.get("Active"))
versions = m.get("versions", m.get("Versions", []))
assert active, "stub assertion failed: active"
active_versions = [v for v in versions if v.get("version", v.get("Version")) == active]
assert len(active_versions) == 1, "stub assertion failed: len(active_versions) == 1"
assert active_versions[0].get("label", active_versions[0].get("Label")), "stub assertion failed: active_versions[0].get(\"label\", active_versions[0].get(\"Label\"))"
next_version = m.get("next", m.get("Next"))
ids = set()
for v in versions:
    version = v.get("version", v.get("Version"))
    if version not in (active, next_version):
        continue
    assert v.get("label", v.get("Label")), "stub assertion failed: v.get(\"label\", v.get(\"Label\"))"
    for member in v.get("members", v.get("Members", [])):
        ids.add(member.get("id", member.get("ID")))
assert len(ids) == want, "stub assertion failed: len(ids) == want"
PY
done

SCALER_PIDS=()
for i in $(seq 1 "$SCALERS"); do
    port="${SCALER_PORTS[$((i-1))]}"
    step "starting placer-$i"
    "$CLUSTER_CTL" placer --config "$WORK/placer-$i.yaml" >"$WORK/placer-$i.log" 2>&1 &
    pid="$!"
    PIDS+=("$pid")
    SCALER_PIDS+=("$pid")
    wait_tcp "$port" "placer-$i"
done

NODE_LINK_ENDPOINT="127.0.0.1:$CONTROL_PORT"
if [ "$CLUSTER_STUB_CASE" = registry-owner-failover ]; then
    alloc_port NODE_LINK_RELAY_PORT "NodeLink fault relay"
    printf '%s\n' "$NODE_LINK_ENDPOINT" >"$WORK/node-link-target"
    python3 "$ROOT/test/source/cluster_stub_relay.py" --port "$NODE_LINK_RELAY_PORT" \
        --target-file "$WORK/node-link-target" >"$WORK/node-link-relay.log" 2>&1 &
    PIDS+=("$!")
    wait_tcp "$NODE_LINK_RELAY_PORT" "NodeLink fault relay"
    NODE_LINK_ENDPOINT="127.0.0.1:$NODE_LINK_RELAY_PORT"
fi

step "starting node-stub-ctl with $NODES nodes"
"$NODE_STUB_CTL" serve \
    --node-link "$NODE_LINK_ENDPOINT" \
    --nodes "$NODES" \
    --node-prefix stub \
    --admin-listen "127.0.0.1:$ADMIN_PORT" \
    --api-listen "127.0.0.1:$API_PORT" \
    --data-listen "127.0.0.1:$DATA_PORT" \
    --label pool=stub \
    --heartbeat 500ms >"$WORK/node-stub.log" 2>&1 &
PIDS+=("$!")
ADMIN="http://127.0.0.1:$ADMIN_PORT"
wait_http "$ADMIN/healthz" "node-stub admin"

python3 - "$ADMIN" "$API_PORT" "$DATA_PORT" <<'PY' || fail "stub nodes did not register distinct API/Data endpoints"
import json, sys, time, urllib.request
admin, api_port, data_port = sys.argv[1:]
for _ in range(200):
    nodes = json.load(urllib.request.urlopen(admin + "/v1/nodes", timeout=2))
    if nodes and all(n.get("api_endpoint") == "127.0.0.1:" + api_port and
                     n.get("data_endpoint") == "127.0.0.1:" + data_port and
                     n.get("api_endpoint") != n.get("data_endpoint") for n in nodes):
        sys.exit(0)
    time.sleep(0.05)
raise SystemExit("stub nodes did not register distinct API/Data endpoints")
PY

step "starting router"
"$CLUSTER_CTL" router --config "$WORK/router.yaml" >"$WORK/router.log" 2>&1 &
PIDS+=("$!")
wait_tcp "$ROUTER_PORT" "router"

step "waiting for node_link credential-pair cache"
python3 - "$ADMIN" "$NODES" <<'PY' || fail "credential pairs were not distributed to all stub nodes"
import json, re, sys, time, urllib.request
admin, want = sys.argv[1], int(sys.argv[2])
last_nodes, last_read_attempt = None, None
exceptions = {}
for _ in range(300):
    try:
        nodes = json.load(urllib.request.urlopen(admin + "/v1/nodes", timeout=1))
        last_nodes, last_read_attempt = nodes, _ + 1
        if len(nodes) == want and all(len(n.get("keys", [])) >= 1 for n in nodes):
            sys.exit(0)
    except Exception as exc:
        name = type(exc).__name__
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,63}", name) or (name not in exceptions and len(exceptions) >= 8):
            name = "other"
        exceptions[name] = exceptions.get(name, 0) + 1
    time.sleep(0.1)
# Print only bounded IDs/counts; never keys, response bodies, or exception messages.
counts = []
if isinstance(last_nodes, list):
    for node in last_nodes[:32]:
        if not isinstance(node, dict):
            counts.append({"node_id": None, "key_count": None})
            continue
        node_id, keys = node.get("node_id"), node.get("keys", [])
        counts.append({
            "node_id": node_id if isinstance(node_id, str) and re.fullmatch(r"stub-[0-9]{1,6}", node_id) else None,
            "key_count": len(keys) if isinstance(keys, list) else None,
        })
print("credential-pair readiness: " + json.dumps({
    "expected_nodes": want,
    "node_count": len(last_nodes) if isinstance(last_nodes, list) else None,
    "last_read_attempt": last_read_attempt,
    "nodes": counts,
    "nodes_truncated": isinstance(last_nodes, list) and len(last_nodes) > 32,
    "exception_counts": exceptions,
}, sort_keys=True), file=sys.stderr)
sys.exit(1)
PY

if [ "$CLUSTER_STUB_CASE" = "registry-redirect" ]; then
    step "checking node_link redirect to node owners"
    python3 - "$ADMIN" <<'PY' || fail "node_link redirect was not observed"
import json, sys, time, urllib.request
admin = sys.argv[1]
last = []
for _ in range(200):
    nodes = json.load(urllib.request.urlopen(admin + "/v1/nodes", timeout=2))
    redirected = [n for n in nodes if n.get("redirect_endpoint")]
    if redirected and all(n.get("link_endpoint") == n.get("redirect_endpoint") for n in redirected):
        sys.exit(0)
    last = nodes
    time.sleep(0.1)
raise SystemExit("stub nodes did not redirect to their owners")
PY
fi

step "checking explicit create -> READY -> data forward"
code="$(create_sandbox "user1/session1" "$WORK/create-session1.body" || true)"
[ "$code" = "201" ] || fail "create user1/session1 returned $code"
IFS=$'\t' read -r SESSION1_SID SESSION1_ENVD_TOKEN \
    < <(sandbox_credentials "$WORK/create-session1.body" "user1/session1") || fail "invalid create response for user1/session1"

step "checking sandbox control forwarding through the node API endpoint"
code="$(http_code "$WORK/get-session1.body" \
    -H "Host: api.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-Kuasar-Route-Key: user1/session1" \
    -H "X-API-KEY: $API_KEY" \
    "http://127.0.0.1:$ROUTER_PORT/sandboxes/$SESSION1_SID" || true)"
[ "$code" = "200" ] || fail "sandbox control GET returned $code"
python3 - "$WORK/get-session1.body" "$SESSION1_SID" <<'PY' || fail "sandbox control response did not preserve the stable ID"
import json, sys
response = json.load(open(sys.argv[1]))
assert response.get("sandboxID") == sys.argv[2], "stub assertion failed: response.get(\"sandboxID\") == sys.argv[2]"
PY

step "checking stable SID connect through Registry CmdConnect"
code="$(http_code "$WORK/connect-session1.body" -X POST \
    -H "Host: api.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-Kuasar-Route-Key: user1/session1" \
    -H "X-API-KEY: $API_KEY" \
    -H "Content-Type: application/json" \
    --data '{"timeout":37}' \
    "http://127.0.0.1:$ROUTER_PORT/sandboxes/$SESSION1_SID/connect" || true)"
[ "$code" = "200" ] || fail "connect user1/session1 returned $code"

python3 - "$WORK/create-session1.body" "$WORK/connect-session1.body" <<'PY' || fail "connect response changed stable identity or credentials"
import json, sys
created = json.load(open(sys.argv[1]))
connected = json.load(open(sys.argv[2]))
for key in ("sandboxID", "envdAccessToken", "trafficAccessToken", "forwardAccessToken"):
    assert connected.get(key) == created.get(key), "stub assertion failed: connected.get(key) == created.get(key)"
assert isinstance(connected.get("templateID"), str) and connected["templateID"], "stub assertion failed: isinstance(connected.get(\"templateID\"), str) and connected[\"templateID\"]"
PY

SESSION1_NODE_SID="$(python3 - "$ADMIN" "$GROUP" "$SESSION1_SID" <<'PY'
import json, sys, urllib.request
admin, group, stable_sid = sys.argv[1:]
commands = json.load(urllib.request.urlopen(admin + "/v1/commands", timeout=2))
creates = [c for c in commands if c.get("kind") == "create" and c.get("cluster", {}).get("route_key") == "user1/session1"]
connects = [c for c in commands if c.get("kind") == "connect" and c.get("cluster", {}).get("route_key") == "user1/session1"]
assert len(creates) == 1, "stub assertion failed: len(creates) == 1"
assert len(connects) == 1, "stub assertion failed: len(connects) == 1"
created, connected = creates[0], connects[0]
# NodeSandboxID is opaque; pre-delivery retries may consume generations.
node_sid = created.get("sid")
assert isinstance(node_sid, str) and node_sid, "create command missing NodeSandboxID"
assert node_sid != stable_sid, "node command used the public stable ID"
assert connected.get("sid") == node_sid, "CmdConnect changed the NodeSandboxID"
for command in (created, connected):
    cluster = command.get("cluster", {})
    assert cluster.get("group") == group, "stub assertion failed: cluster group"
    assert cluster.get("route_key") == "user1/session1", "stub assertion failed: cluster route key"
    assert cluster.get("stable_id") == stable_sid, "stub assertion failed: cluster stable ID"
print(node_sid)
PY
)" || fail "CmdConnect did not preserve the node identity and cluster context"

step "checking cluster exec-session issuance through Registry CmdExecSession"
code="$(http_code "$WORK/exec-session1.response" -D "$WORK/exec-session1.headers" -X POST \
    -H "Host: api.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-Kuasar-Route-Key: user1/session1" \
    -H "X-API-KEY: $API_KEY" \
    -H "Content-Type: application/json" \
    --data '{"ttlSeconds":60,"conditions":[{"expr":"request.argv == [\u0027/bin/true\u0027]"}]}' \
    "http://127.0.0.1:$ROUTER_PORT/sandboxes/$SESSION1_SID/exec-sessions" || true)"
[ "$code" = "201" ] || fail "exec-session user1/session1 returned $code"

python3 - "$WORK/exec-session1.response" "$WORK/exec-session1.headers" <<'PY' || fail "invalid exec-session response contract"
import json, sys
response_path, headers_path = sys.argv[1:]
response = json.load(open(response_path))
assert set(response) == {"execAccessToken"}, "stub assertion failed: set(response) == {\"execAccessToken\"}"
assert isinstance(response["execAccessToken"], str) and response["execAccessToken"], "stub assertion failed: isinstance(response[\"execAccessToken\"], str) and response[\"execAccessToken\"]"
headers = {}
for line in open(headers_path):
    if ":" not in line:
        continue
    name, value = line.split(":", 1)
    headers.setdefault(name.strip().lower(), []).append(value.strip())
assert headers.get("cache-control") == ["no-store"], "stub assertion failed: headers.get(\"cache-control\") == [\"no-store\"]"
PY

python3 - "$ADMIN" "$GROUP" "$SESSION1_SID" "$WORK/exec-session1.response" "$WORK" "$SESSION1_NODE_SID" <<'PY' || \
    fail "CmdExecSession did not preserve identity or exposed its token"
import json, pathlib, sys, urllib.request
admin, group, stable_sid, response_path, work_dir, node_sid = sys.argv[1:]
token = json.load(open(response_path))["execAccessToken"]
condition = "request.argv == ['/bin/true']"
commands = json.load(urllib.request.urlopen(admin + "/v1/commands", timeout=2))
events = json.load(urllib.request.urlopen(admin + "/v1/events", timeout=2))
exec_commands = [
    command for command in commands
    if command.get("kind") == "exec_session" and
       command.get("cluster", {}).get("route_key") == "user1/session1"
]
assert len(exec_commands) == 1, "stub assertion failed: len(exec_commands) == 1"
command = exec_commands[0]
assert command.get("sid") == node_sid, "CmdExecSession changed the NodeSandboxID"
assert command.get("profile") == "e2b", "stub assertion failed: command.get(\"profile\") == \"e2b\""
cluster = command.get("cluster", {})
assert cluster.get("group") == group, "stub assertion failed: cluster.get(\"group\") == group"
assert cluster.get("route_key") == "user1/session1", "stub assertion failed: cluster.get(\"route_key\") == \"user1/session1\""
assert cluster.get("stable_id") == stable_sid, "stub assertion failed: cluster.get(\"stable_id\") == stable_sid"
observed = json.dumps({"commands": commands, "events": events}, separators=(",", ":"))
observed += "".join(path.read_text() for path in pathlib.Path(work_dir).glob("*.log"))
assert token not in observed, "exec access token appeared in node-stub observations"
assert condition not in observed, "exec condition appeared in node-stub observations"
PY

step "checking invalid exec KAT rejection at Router and node data endpoint"
python3 - "$ROUTER_PORT" "$DATA_PORT" "$GROUP" "$ADMIN" "$SESSION1_SID" "$SESSION1_NODE_SID" <<'PY' || \
    fail "invalid exec KAT reached lifecycle or data-plane handling"
import json, socket, sys, urllib.request
router_port, node_port, group, admin, stable_sid, node_sid = sys.argv[1:]

def observations():
    commands = json.load(urllib.request.urlopen(admin + "/v1/commands", timeout=2)) or []
    hits = json.load(urllib.request.urlopen(admin + "/v1/data-hits", timeout=2)) or []
    # Registry group reconciliation runs independently of these CONNECTs.
    # Count every lifecycle command and data hit, excluding only its background
    # group configuration get/put traffic. Never print credential-bearing rows.
    lifecycle = [command for command in commands if command.get("kind") not in ("group_get", "group_put")]
    return len(lifecycle), len(hits)

def rejected_connect(port, sandbox_id, include_cluster):
    headers = [
        "CONNECT sandbox:443 HTTP/1.1",
        "Host: sandbox:443",
        "E2b-Sandbox-Id: " + sandbox_id,
        "E2b-Sandbox-Service: exec",
        "E2b-Sandbox-Port: 8123",
        "X-Access-Token: not-a-kat",
    ]
    if include_cluster:
        headers.extend([
            "X-Kuasar-Sandbox-Group: " + group,
            "X-Kuasar-Route-Key: user1/session1",
        ])
    request = ("\r\n".join(headers) + "\r\n\r\n").encode()
    with socket.create_connection(("127.0.0.1", int(port)), timeout=5) as conn:
        conn.settimeout(5)
        conn.sendall(request)
        stream = conn.makefile("rb")
        status = stream.readline().decode("ascii", "strict").rstrip("\r\n")
        assert status.startswith("HTTP/1.1 401 "), "stub assertion failed: status.startswith(\"HTTP/1.1 401 \")"

before = observations()
rejected_connect(router_port, stable_sid, True)
rejected_connect(node_port, node_sid, False)
after = observations()
assert after == before, "invalid KAT changed lifecycle/data counts"
PY

step "checking conditioned service=exec ctl admission and denial"
python3 - "$ROUTER_PORT" "$GROUP" "$SESSION1_SID" "$WORK/exec-session1.response" "$ADMIN" <<'PY' || \
    fail "cluster exec CONNECT did not enforce the ctl request gate"
import json, socket, struct, sys, urllib.request
router_port, group, stable_sid, response_path, admin = sys.argv[1:]
token = json.load(open(response_path))["execAccessToken"]
headers = [
    "CONNECT sandbox:443 HTTP/1.1",
    "Host: sandbox:443",
    "E2b-Sandbox-Id: " + stable_sid,
    "E2b-Sandbox-Service: exec",
    "E2b-Sandbox-Port: 8123",
    "X-Kuasar-Sandbox-Group: " + group,
    "X-Kuasar-Route-Key: user1/session1",
    "X-Access-Token: " + token,
]

def read_head(stream):
    status = stream.readline().decode("ascii", "strict").rstrip("\r\n")
    response_headers = {}
    while True:
        line = stream.readline().decode("ascii", "strict")
        if line == "\r\n":
            break
        name, value = line.split(":", 1)
        response_headers[name.strip().lower()] = value.strip()
    return status, response_headers

def exec_frame(argv):
    payload = json.dumps({"type": "exec_request", "exec": {"argv": argv}}, separators=(",", ":")).encode()
    return struct.pack("<I", len(payload)) + payload

def connect(argv):
    # One send covers both the outer CONNECT and the already-buffered ctl frame.
    request = ("\r\n".join(headers) + "\r\n\r\n").encode() + exec_frame(argv)
    with socket.create_connection(("127.0.0.1", int(router_port)), timeout=5) as conn:
        conn.settimeout(5)
        conn.sendall(request)
        conn.shutdown(socket.SHUT_WR)
        stream = conn.makefile("rb")
        outer_status, _ = read_head(stream)
        assert outer_status.startswith("HTTP/1.1 200 "), "stub assertion failed: outer_status.startswith(\"HTTP/1.1 200 \")"
        return stream.read()

assert connect(["/bin/true"]) == b"exec-admitted"
before = len(json.load(urllib.request.urlopen(admin + "/v1/data-hits", timeout=2)))
denied = connect(["/bin/false"])
assert len(denied) >= 4, "stub assertion failed: len(denied) >= 4"
size = struct.unpack("<I", denied[:4])[0]
error = json.loads(denied[4:4+size])
assert error == {"type": "error", "msg": "exec request rejected"}, "stub assertion failed: error == {\"type\": \"error\", \"msg\": \"exec request rejected\"}"
assert len(denied) == 4 + size, "stub assertion failed: len(denied) == 4 + size"
after = len(json.load(urllib.request.urlopen(admin + "/v1/data-hits", timeout=2)))
assert after == before, "stub assertion failed: after == before"
PY

python3 - "$ADMIN" "$GROUP" "$SESSION1_SID" "$SESSION1_NODE_SID" <<'PY' || fail "exec tunnel did not reach the current NodeSandboxID"
import json, sys, urllib.request
admin, group, stable_sid, node_sid = sys.argv[1:]
hits = json.load(urllib.request.urlopen(admin + "/v1/data-hits", timeout=2))
exec_hits = [hit for hit in hits if hit.get("path") == "/exec-admitted"]
assert len(exec_hits) == 1, "stub assertion failed: len(exec_hits) == 1"
hit = exec_hits[0]
assert hit.get("sid") == node_sid, "exec tunnel changed the NodeSandboxID"
assert hit.get("method") == "EXEC", "stub assertion failed: hit.get(\"method\") == \"EXEC\""
assert hit.get("host") == "exec", "stub assertion failed: hit.get(\"host\") == \"exec\""
cluster = hit.get("cluster", {})
assert cluster.get("group") == group, "stub assertion failed: cluster.get(\"group\") == group"
assert cluster.get("route_key") == "user1/session1", "stub assertion failed: cluster.get(\"route_key\") == \"user1/session1\""
assert cluster.get("stable_id") == stable_sid, "stub assertion failed: cluster.get(\"stable_id\") == stable_sid"
assert "/bin/true" not in json.dumps(exec_hits, separators=(",", ":")), "stub assertion failed: \"/bin/true\" not in json.dumps(exec_hits, separators=(\",\", \":\"))"
PY

code="$(retry_code 204 "$WORK/data1.body" \
    -H "Host: 49983-$SESSION1_SID.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-Kuasar-Route-Key: user1/session1" \
    -H "X-Access-Token: $SESSION1_ENVD_TOKEN" \
    "http://127.0.0.1:$ROUTER_PORT/health" || true)"
[ "$code" = "204" ] || fail "data for user1/session1 returned $code"

python3 - "$ADMIN" "$GROUP" <<'PY' || fail "first data hit was not recorded with the expected group"
import json, sys, urllib.request
hits = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/data-hits", timeout=2))
assert hits, "no data hits"
last = hits[-1]
location = last.get("cluster", {})
assert location["group"] == sys.argv[2], "stub assertion failed: location[\"group\"] == sys.argv[2]"
assert location["route_key"] == "user1/session1", "stub assertion failed: location[\"route_key\"] == \"user1/session1\""
PY

if [ "$CLUSTER_STUB_CASE" = "registry-placer-ha" ]; then
    step "checking placer failover after one placer exits"
    kill "${SCALER_PIDS[0]}" 2>/dev/null || true
    wait "${SCALER_PIDS[0]}" 2>/dev/null || true
    code="$(create_sandbox "user1/session-placer-failover" "$WORK/create-placer-ha.body" || true)"
    [ "$code" = "201" ] || fail "create after placer failure returned $code"
    IFS=$'\t' read -r PLACER_HA_SID PLACER_HA_ENVD_TOKEN \
        < <(sandbox_credentials "$WORK/create-placer-ha.body" "user1/session-placer-failover") || \
        fail "invalid create response after placer failure"
    code="$(retry_code 204 "$WORK/data-placer-ha.body" \
        -H "Host: 49983-$PLACER_HA_SID.$DOMAIN" \
        -H "X-Kuasar-Sandbox-Group: $GROUP" \
        -H "X-Kuasar-Route-Key: user1/session-placer-failover" \
        -H "X-Access-Token: $PLACER_HA_ENVD_TOKEN" \
        "http://127.0.0.1:$ROUTER_PORT/health" || true)"
    [ "$code" = "204" ] || fail "data after placer failure returned $code"
fi

if [ "$CLUSTER_STUB_CASE" = "registry-joint" ]; then
    step "checking joint route visibility from next-only registry"
    list_registry_routes "${CONTROL_PORTS[3]}" "$WORK/joint-routes.json"
    python3 - "$WORK/joint-routes.json" <<'PY' || fail "next-only registry did not expose the ready route"
import json, sys
routes = json.load(open(sys.argv[1]))
assert any(r.get("sandboxID") and r.get("state") == "ready" for r in routes), "stub assertion failed: any(r.get(\"sandboxID\") and r.get(\"state\") == \"ready\" for r in routes)"
PY

    step "cutting registry membership over to version 2 with old_grace version 1"
    for i in 1 2 3 4; do
        port="${CONTROL_PORTS[$((i-1))]}"
        cat >"$WORK/registry-$i.yaml" <<EOF
member:
  id: registry-$i
  listen: "127.0.0.1:$port"
$STORAGE_YAML
placement:
  candidates: 2
  zone_admit_max: "yellow"
membership:
  active: 2
  old_grace: 1
  versions:
    - version: 1
      members:
$ACTIVE_MEMBERS_YAML
    - version: 2
      members:
$NEXT_MEMBERS_YAML  owners:
    route_link: $ROUTE_OWNER_COUNT
    node_link: $NODE_OWNER_COUNT
    placer_link: $SCALE_OWNER_COUNT
    node_list: $NODE_LIST_OWNER_COUNT
node_link:
  heartbeat_interval: "500ms"
  node_dead_after: "3s"
route_link:
  park_timeout: "5s"
EOF
        code="$(http_code "$WORK/reload-$i.body" -X POST "http://127.0.0.1:$port/cluster/reload" || true)"
        [ "$code" = "204" ] || fail "registry-$i cutover reload returned $code"
    done

    step "checking registries report active membership version 2 with old_grace version 1"
    for i in 1 2 3 4; do
        port="${CONTROL_PORTS[$((i-1))]}"
        python3 - "http://127.0.0.1:$port" <<'PY' || fail "registry cutover membership check failed on $port"
import json, sys, urllib.request
m = json.load(urllib.request.urlopen(sys.argv[1] + "/cluster/membership", timeout=2))
assert m.get("active", m.get("Active")) == 2, "stub assertion failed: m.get(\"active\", m.get(\"Active\")) == 2"
assert not m.get("next", m.get("Next", 0)), "stub assertion failed: not m.get(\"next\", m.get(\"Next\", 0))"
assert m.get("old_grace", m.get("OldGrace")) == 1, "stub assertion failed: m.get(\"old_grace\", m.get(\"OldGrace\")) == 1"
PY
    done

    step "checking router/placer refresh through known members after cutover"
    code="$(create_sandbox "user1/session-cutover" "$WORK/create-cutover.body" || true)"
    [ "$code" = "201" ] || fail "create after registry cutover returned $code"
    IFS=$'\t' read -r CUTOVER_SID CUTOVER_ENVD_TOKEN \
        < <(sandbox_credentials "$WORK/create-cutover.body" "user1/session-cutover") || \
        fail "invalid create response after registry cutover"
    code="$(retry_code 204 "$WORK/data-cutover.body" \
        -H "Host: 49983-$CUTOVER_SID.$DOMAIN" \
        -H "X-Kuasar-Sandbox-Group: $GROUP" \
        -H "X-Kuasar-Route-Key: user1/session-cutover" \
        -H "X-Access-Token: $CUTOVER_ENVD_TOKEN" \
        "http://127.0.0.1:$ROUTER_PORT/health" || true)"
    [ "$code" = "204" ] || fail "data after registry cutover returned $code"

    python3 - "$ADMIN" "$GROUP" <<'PY' || fail "cutover data hit was not recorded with the expected route key"
import json, sys, urllib.request
hits = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/data-hits", timeout=2))
assert hits, "no data hits"
last = hits[-1]
location = last.get("cluster", {})
assert location["group"] == sys.argv[2], "stub assertion failed: location[\"group\"] == sys.argv[2]"
assert location["route_key"] == "user1/session-cutover", "stub assertion failed: location[\"route_key\"] == \"user1/session-cutover\""
PY
fi

create_count_before="$(python3 - "$ADMIN" <<'PY'
import json, sys, urllib.request
cmds = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/commands", timeout=2))
def route_key(c):
    return c.get("cluster", {}).get("route_key")
print(sum(1 for c in cmds if c.get("kind") == "create" and route_key(c) == "user1/session1"))
PY
)"
[ "$create_count_before" = "1" ] || fail "expected one create for user1/session1 before active-cache check, got $create_count_before"

step "checking active route cache"
code="$(retry_code 204 "$WORK/data2.body" \
    -H "Host: 49983-$SESSION1_SID.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-Kuasar-Route-Key: user1/session1" \
    -H "X-Access-Token: $SESSION1_ENVD_TOKEN" \
    "http://127.0.0.1:$ROUTER_PORT/health" || true)"
[ "$code" = "204" ] || fail "second data request for user1/session1 returned $code"

create_count_after="$(python3 - "$ADMIN" <<'PY'
import json, sys, urllib.request
cmds = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/commands", timeout=2))
def route_key(c):
    return c.get("cluster", {}).get("route_key")
print(sum(1 for c in cmds if c.get("kind") == "create" and route_key(c) == "user1/session1"))
PY
)"
[ "$create_count_after" = "$create_count_before" ] || fail "active route cache caused another create ($create_count_before -> $create_count_after)"

step "checking build_register"
code="$(http_code "$WORK/build.body" -X POST \
    -H "Host: api.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-API-KEY: $API_KEY" \
    -H "Content-Type: application/json" \
    --data '{"name":"stub-template","cpuCount":1,"memoryMB":128}' \
    "http://127.0.0.1:$ROUTER_PORT/v3/templates" || true)"
[ "$code" = "202" ] || fail "build register returned $code"

IFS=$'\t' read -r BUILD_ID TEMPLATE_ID < <(python3 - "$WORK/build.body" <<'PY'
import json, sys
response = json.load(open(sys.argv[1]))
build_id, template_id = response.get("buildID"), response.get("templateID")
assert isinstance(build_id, str) and build_id, "stub assertion failed: isinstance(build_id, str) and build_id"
assert isinstance(template_id, str) and template_id, "stub assertion failed: isinstance(template_id, str) and template_id"
print(build_id + "\t" + template_id)
PY
) || fail "build register response omitted identifiers"
step "checking build follow-up forwarding through the node API endpoint"
code="$(retry_code 200 "$WORK/build-status.body" \
    -H "Host: api.$DOMAIN" \
    -H "X-Kuasar-Sandbox-Group: $GROUP" \
    -H "X-API-KEY: $API_KEY" \
    "http://127.0.0.1:$ROUTER_PORT/v2/templates/$TEMPLATE_ID/builds/$BUILD_ID/status" || true)"
[ "$code" = "200" ] || fail "build status follow-up returned $code"

python3 - "$ADMIN" <<'PY' || fail "build_register command with default e2b profile was not observed"
import json, sys, urllib.request
cmds = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/commands", timeout=2))
assert any(c.get("kind") == "build_register" and c.get("profile") == "e2b" for c in cmds), "stub assertion failed: any(c.get(\"kind\") == \"build_register\" and c.get(\"profile\") == \"e2b\" for c in cmds)"
PY

step "checking unowned node-local route isolation"
"$NODE_STUB_CTL" sandbox orphan --admin "$ADMIN" --node stub-1 --sid sb-orphan >"$WORK/orphan.out"
python3 - "$ADMIN" <<'PY' || fail "unowned node-local route triggered a delete command"
import json, sys, time, urllib.request
admin = sys.argv[1]
time.sleep(1)
cmds = json.load(urllib.request.urlopen(admin + "/v1/nodes/stub-1/commands", timeout=2))
assert not any(c.get("kind") == "delete" and c.get("sid") == "sb-orphan" for c in cmds), "stub assertion failed: not any(c.get(\"kind\") == \"delete\" and c.get(\"sid\") == \"sb-orphan\" for c in cmds)"
PY

if [ "$CLUSTER_STUB_CASE" = registry-owner-failover ] || [ "$CLUSTER_STUB_BACKEND" = sqlite ]; then
    step "killing the original Registry process after durable objects exist"
    curl -sS --noproxy '*' "$ADMIN/v1/events" >"$WORK/events-before-registry-loss.json"
    if [ "$CLUSTER_STUB_CASE" = registry-owner-failover ]; then
        printf '127.0.0.1:%s\n' "${CONTROL_PORTS[1]}" >"$WORK/node-link-target.next"
        mv "$WORK/node-link-target.next" "$WORK/node-link-target"
    fi
    kill -KILL "${REGISTRY_PIDS[0]}"
    wait "${REGISTRY_PIDS[0]}" 2>/dev/null || true
    if [ "$CLUSTER_STUB_BACKEND" = sqlite ]; then
        "$CLUSTER_CTL" registry --config "$WORK/registry-1.yaml" >"$WORK/registry-1-restarted.log" 2>&1 &
        PIDS+=("$!")
        wait_tcp "$CONTROL_PORT" "restarted SQLite Registry"
    fi
    # Reusing this physical execution requires its owner to reconnect; an
    # unrelated node handshake does not establish readiness for this sandbox.
    python3 - "$ADMIN" "$WORK/events-before-registry-loss.json" "$SESSION1_NODE_SID" <<'PY' || fail "Sandbox owner NodeLink did not reconnect after Registry loss"
import json,sys,time,urllib.request
admin,before,node_sid=sys.argv[1:]
commands=json.load(urllib.request.urlopen(admin+'/v1/commands',timeout=2))
creates=[command for command in commands if command.get('kind')=='create' and command.get('sid')==node_sid]
assert len(creates)==1, 'expected exactly one original owner command'
owner=creates[0]['node_id']
def sessions(events):
    return sum(event.get('type') == 'node_link_session' and event.get('node_id') == owner for event in events)
initial=sessions(json.load(open(before)))
for _ in range(200):
    events=json.load(urllib.request.urlopen(admin+'/v1/events',timeout=2))
    if sessions(events)>initial: break
    time.sleep(.1)
else: raise SystemExit('no new NodeLink session after process loss')
PY
    code="$(retry_code 201 "$WORK/recovered-session1.body" -X POST \
        -H "Host: api.$DOMAIN" -H "X-Kuasar-Sandbox-Group: $GROUP" \
        -H "X-Kuasar-Route-Key: user1/session1" -H "X-API-KEY: $API_KEY" \
        -H 'Content-Type: application/json' --data '{}' \
        "http://127.0.0.1:$ROUTER_PORT/sandboxes" || true)"
    [ "$code" = 201 ] || fail "existing object did not recover after Registry loss ($code)"
    python3 - "$WORK/create-session1.body" "$WORK/recovered-session1.body" "$ADMIN" <<'PY' || fail "Registry loss changed identity or repeated execution"
import json,sys,urllib.request
before,after,admin=sys.argv[1:]
a,b=json.load(open(before)),json.load(open(after))
for key in ('sandboxID','envdAccessToken','trafficAccessToken','forwardAccessToken'):
    assert a[key]==b[key], 'existing identity/credential changed after Registry loss'
commands=json.load(urllib.request.urlopen(admin+'/v1/commands',timeout=2))
assert sum(c.get('kind')=='create' and c.get('cluster',{}).get('route_key')=='user1/session1' for c in commands)==1, 'existing execution was dispatched again'
PY
    code="$(create_sandbox "user1/after-registry-loss" "$WORK/create-after-registry-loss.body" || true)"
    [ "$code" = 201 ] || fail "new Group admission did not recover after Registry loss ($code)"
fi

step "checking reboot-empty cleanup"
python3 - "$ADMIN" "$WORK/first_sandbox.env" <<'PY'
import json, shlex, sys, urllib.request
nodes = json.load(urllib.request.urlopen(sys.argv[1] + "/v1/nodes", timeout=2))
for n in nodes:
    for s in n.get("sandboxes", []):
        location = s.get("cluster", {})
        if location.get("route_key") == "user1/session1":
            open(sys.argv[2], "w").write("NODE=%s\nSID=%s\nSTABLE_SID=%s\n" % (shlex.quote(n["node_id"]), shlex.quote(s["sid"]), shlex.quote(location["stable_id"])))
            sys.exit(0)
raise SystemExit("sandbox not found")
PY
# shellcheck disable=SC1090
source "$WORK/first_sandbox.env"
"$NODE_STUB_CTL" node reboot-empty "$NODE" --admin "$ADMIN" >"$WORK/reboot.out"

python3 - "$ADMIN" "$SID" <<'PY' || fail "reboot-empty did not clear the node-local sandbox"
import json, sys, time, urllib.request
admin, sid = sys.argv[1], sys.argv[2]
for _ in range(100):
    nodes = json.load(urllib.request.urlopen(admin + "/v1/nodes", timeout=2))
    if all(s.get("sid") != sid for n in nodes for s in n.get("sandboxes", [])):
        sys.exit(0)
    time.sleep(0.1)
sys.exit(1)
PY

ROUTE_LIST_PORT="$CONTROL_PORT"
if [ "$CLUSTER_STUB_CASE" = "registry-joint" ]; then
    ROUTE_LIST_PORT="${CONTROL_PORTS[3]}"
elif [ "$CLUSTER_STUB_CASE" = registry-owner-failover ]; then
    ROUTE_LIST_PORT="${CONTROL_PORTS[1]}"
fi
list_registry_routes "$ROUTE_LIST_PORT" "$WORK/routes.json" "$STABLE_SID" \
    || fail "route_link still contains rebooted sandbox"

# Optional measurement on the same verified product-process fixture.
if [ -n "${CLUSTER_BENCH_OUTPUT:-}" ]; then
    [ "$CLUSTER_STUB_CASE" = registry-n1 ] || fail "benchmark requires CLUSTER_STUB_CASE=registry-n1"
    export CLUSTER_BENCH_PORT="$ROUTER_PORT" CLUSTER_BENCH_GROUP="$GROUP"
    export CLUSTER_BENCH_KEY="$API_KEY" CLUSTER_BENCH_DOMAIN="$DOMAIN"
    export CLUSTER_BENCH_PIDS="${PIDS[*]}" CLUSTER_BENCH_BACKEND="$CLUSTER_STUB_BACKEND"
    export CLUSTER_BENCH_NODES="$NODES"
    export CLUSTER_BENCH_ADMIN="$ADMIN"
    python3 "$ROOT/test/e2e/lib/cluster_benchmark.py"
fi

echo "PASS source/cluster-stub"
