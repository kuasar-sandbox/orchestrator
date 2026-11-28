#!/usr/bin/env bash
# Build the declared helpers requested by the admitted E2E plan.
# kuasar-helper-selection: positional-v1
set -euo pipefail
[ "$#" -ge 2 ] || { echo 'usage: build-e2e-helpers.sh ARCH OUTPUT [HELPER ...]' >&2; exit 2; }
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
arch="$1"; output="$2"; shift 2
case "$arch" in x86_64) export GOARCH=amd64 ;; aarch64) export GOARCH=arm64 ;; *) exit 2 ;; esac
[ "$#" -gt 0 ] || set -- custom-proxy telemetry-grpc-probe node-ctl-runner-test nodelink-fault-relay \
    proxy-lifecycle proxy-lifecycle-target node-ctl-inplace-target custom-proxy-inplace-target fdbserver-test fdbcli-test
declare -A selected=()
for helper in "$@"; do
    case "$helper" in
        custom-proxy|telemetry-grpc-probe|node-ctl-runner-test|nodelink-fault-relay|proxy-lifecycle|proxy-lifecycle-target|node-ctl-inplace-target|custom-proxy-inplace-target|fdbserver-test|fdbcli-test) ;;
        *) exit 2 ;;
    esac
    [ -z "${selected[$helper]:-}" ] || exit 2
    selected[$helper]=1
done
export GOOS=linux CGO_ENABLED=0 REQUIRE_PROXY=1
source "$ROOT/scripts/ci-e2e-build.sh"
mkdir -p "$output"
WORK="$(cd "$output" && pwd)"
SCRIPT_DIR="$ROOT/test/e2e"
CUSTOM_PROXY_SOURCE_ROOT="$ROOT"
CUSTOM_PROXY_BIN="$WORK/custom-proxy"
for helper in "$@"; do
    case "$helper" in
        custom-proxy) build_custom_proxy ;;
        telemetry-grpc-probe) build_telemetry_grpc ;;
        node-ctl-runner-test)
            e2e_go -C "$ROOT" test -c -trimpath -o "$WORK/$helper" ./cmd/node-ctl ;;
        nodelink-fault-relay|proxy-lifecycle)
            e2e_go -C "$ROOT" build -trimpath -o "$WORK/$helper" "./test/e2e/$helper" ;;
        proxy-lifecycle-target)
            e2e_go -C "$ROOT" build -trimpath -ldflags '-X main.buildIdentity=target' \
                -o "$WORK/$helper" ./test/e2e/proxy-lifecycle ;;
        node-ctl-inplace-target)
            e2e_go -C "$ROOT" build -trimpath -ldflags '-buildid=orchestrator-node-ctl-inplace-target' \
                -o "$WORK/$helper" ./cmd/node-ctl ;;
        custom-proxy-inplace-target)
            e2e_go -C "$ROOT" build -trimpath -ldflags '-buildid=orchestrator-inplace-target' \
                -o "$WORK/$helper" ./examples/custom-proxy ;;
    esac
done
# Cluster cases consume this authenticated server/client pair. Preserve its
# native runtime validation and direct delivery when both outputs are selected.
if [ -n "${selected[fdbserver-test]:-}" ] && [ -n "${selected[fdbcli-test]:-}" ]; then
    python3 -B "$ROOT/scripts/test_fdb_assets.py" --arch "$arch" --output "$WORK"
elif [ -n "${selected[fdbserver-test]:-}${selected[fdbcli-test]:-}" ]; then
    work="$(mktemp -d)"
    trap 'rm -rf "$work"' EXIT
    python3 -B "$ROOT/scripts/test_fdb_assets.py" --arch "$arch" --output "$work"
    for helper in fdbserver-test fdbcli-test; do
        if [ -n "${selected[$helper]:-}" ]; then install -m 0755 "$work/$helper" "$WORK/$helper"; fi
    done
fi
