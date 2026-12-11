#!/usr/bin/env bash
# Compile and run the isolated actual-systemd resource-pool placement fixture.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
go test -c -o "$work/resource-pools.test" ./internal/orch
privilege=()
if [ "$(id -u)" -ne 0 ]; then privilege=(sudo -n); fi
"${privilege[@]}" env REQUIRE_RESOURCE_POOL_SYSTEMD=1 \
  RESOURCE_POOL_NUMA_NODES="${RESOURCE_POOL_NUMA_NODES:-0}" \
  "$work/resource-pools.test" -test.v -test.timeout=90s -test.run=TestResourcePoolSystemdPlacement

# Concurrent finalizers must not lose the systemd stop job's completion event.
go test -c -o "$work/launcher.test" ./internal/launcher
"${privilege[@]}" env REQUIRE_LAUNCHER_SYSTEMD=1 \
  "$work/launcher.test" -test.v -test.timeout=30s -test.run=TestSystemdConcurrentStops

# Matched CID sessions and separation, including pre-Split process death.
go test -c -o "$work/holder-wire.test" ./internal/nodectl
"${privilege[@]}" env KUASAR_HOLDER_WIRE_SYSTEMD=1 "$work/holder-wire.test" -test.v -test.timeout=90s -test.run='^TestHolderWireSystemdRestart$'
go test -c -o "$work/holder-scope.test" github.com/kuasar-sandbox/sandboxer/pkg/resource
"${privilege[@]}" env KUASAR_HOLDER_SYSTEMD_TEST=1 "$work/holder-scope.test" -test.v -test.timeout=90s -test.run='^TestHolderSeparationSystemd$'
