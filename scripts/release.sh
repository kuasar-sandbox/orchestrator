#!/usr/bin/env bash

set -euo pipefail
umask 022

NAME=orchestrator
TOOL_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT="${RELEASE_SOURCE_ROOT:-$TOOL_ROOT}"
[ -d "$ROOT" ] && [ ! -L "$ROOT" ] || { echo "release: invalid selected source root" >&2; exit 1; }
ROOT="$(cd "$ROOT" && pwd -P)"
WORK="$(mktemp -d)"
trap 'chmod -R u+w "$WORK"; rm -rf "$WORK"' EXIT
# shellcheck source=scripts/release-materials.sh
source "${TOOL_ROOT:-$ROOT}/scripts/release-materials.sh"

fail() {
  echo "release: $*" >&2
  exit 1
}

validate_version() {
  [[ "$1" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$ ]] \
    || fail "version must match vX.Y.Z or vX.Y.Z-preview.YYYYMMDD[.N]"
}

normalize_arch() {
  case "$1" in
    amd64|x86_64) printf 'x86_64\n' ;;
    arm64|aarch64) printf 'aarch64\n' ;;
    *) fail "unsupported release architecture: $1" ;;
  esac
}

archive_name() {
  local version="$1" arch
  validate_version "$version"
  arch="$(normalize_arch "$2")"
  printf '%s-%s-linux-%s.tar.gz\n' "$NAME" "$version" "$arch"
}

copy_file() {
  local source="$1" destination="$2"
  local checkout="$ROOT"
  [ -f "$checkout/$source" ] || fail "missing release input: $source"
  mkdir -p "$(dirname "$STAGE/$destination")"
  install -m 0644 "$checkout/$source" "$STAGE/$destination"
}

copy_executable() {
  local source="$1" destination="$2"
  [ -x "$source" ] || fail "missing executable release input: $source"
  mkdir -p "$(dirname "$STAGE/$destination")"
  install -m 0755 "$source" "$STAGE/$destination"
}

copy_root_executable() {
  local source="$1" destination="$2"
  [ -x "$ROOT/$source" ] || fail "missing executable release input: $ROOT/$source"
  mkdir -p "$(dirname "$STAGE/$destination")"
  install -m 0755 "$ROOT/$source" "$STAGE/$destination"
}

# Inspect headers without executing target payloads on the build host.
check_target_binary() {
  local file="$1" machine
  case "$2" in
    x86_64) machine='Advanced Micro Devices X86-64' ;;
    aarch64) machine='AArch64' ;;
    *) fail "invalid target: $2" ;;
  esac
  LC_ALL=C readelf -h "$file" | awk -F: -v machine="$machine" '
    { gsub(/^[ \t]+|[ \t]+$/, "", $1); gsub(/^[ \t]+|[ \t]+$/, "", $2) }
    $1 == "Class" { class++; if ($2 != "ELF64") bad=1 }
    $1 == "Data" { data++; if ($2 != "2\047s complement, little endian") bad=1 }
    $1 == "Machine" { arch++; if ($2 != machine) bad=1 }
    END { exit bad || class != 1 || data != 1 || arch != 1 }
  ' || fail "${3:-payload} has the wrong ELF target ($2): $file"
}

check_go_binary() {
  local file="$1" info name expected_cgo=0
  name="$(basename "$file")"
  case "$name" in node-ctl|cluster-ctl|node-stub-ctl|e2b-key-ctl) ;; *) fail "unexpected Go release payload: $name" ;; esac
  [ "$name" != cluster-ctl ] || expected_cgo=1
  local target_arch="$2" go_arch
  case "$target_arch" in x86_64) go_arch=amd64 ;; aarch64) go_arch=arm64 ;; *) fail "invalid target: $target_arch" ;; esac
  info="$(go version -m "$file" 2>/dev/null)" \
    || fail "Go build info is missing from $file"
  awk -F '\t' -v expected="github.com/kuasar-sandbox/orchestrator/cmd/$name" '
    $2 == "path" { paths++; if ($3 != expected) bad=1 }
    $2 == "mod" { modules++; if ($3 != "github.com/kuasar-sandbox/orchestrator") bad=1 }
    END { exit bad || paths != 1 || modules != 1 }
  ' <<< "$info" || fail "Go release payload must be the $name main package: $file"
  awk -F '\t' -v expected_arch="$go_arch" -v expected_cgo="$expected_cgo" '
    $2 == "build" && $3 ~ /^GOOS=/ { os++; if ($3 != "GOOS=linux") bad=1 }
    $2 == "build" && $3 ~ /^GOARCH=/ { arch++; if ($3 != "GOARCH=" expected_arch) bad=1 }
    $2 == "build" && $3 ~ /^CGO_ENABLED=/ { cgo++; if ($3 != "CGO_ENABLED=" expected_cgo) bad=1 }
    END { exit bad || os != 1 || arch != 1 || cgo != 1 }
  ' <<< "$info" || fail "Go release payload must target linux/$go_arch with CGO_ENABLED=$expected_cgo: $file"
  if [ "$name" = cluster-ctl ]; then
    awk -F '\t' '
      $2 == "build" && $3 ~ /^-tags=/ {
        tags=substr($3, 7); count=split(tags, values, /[, ]/)
        for (i=1; i<=count; i++) if (values[i] == "fdb") found=1
      }
      END { exit !found }
    ' <<< "$info" || fail "cluster-ctl must be built with the fdb tag: $file"
  fi
  check_target_binary "$file" "$target_arch"
}

validate_archive_paths() {
  local archive="$1"
  if [ "${RELEASE_ARCHIVE_VALIDATOR+x}" = x ]; then
    [ -x "$RELEASE_ARCHIVE_VALIDATOR" ] || fail "trusted release archive validator is not executable"
    "$RELEASE_ARCHIVE_VALIDATOR" "$archive" \
      || fail "$archive contains an unsafe type, mode or ownership, or violates the exact entry contract"
    return
  fi
  # This standard-library-only host parser is independent of the product module.
  GO111MODULE=off GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local GOOS='' GOARCH='' \
    GOAMD64=v1 CGO_ENABLED=0 GOEXPERIMENT='' go run "${TOOL_ROOT:-$ROOT}/scripts/release-archive-validator.go" "$archive" \
    || fail "$archive contains an unsafe type, mode or ownership, or violates the exact entry contract"
}


validate_bundle() {
  [ "$#" -eq 3 ] || fail "usage: release.sh validate <version> <arch> <bundle-dir>"
  local version="$1" arch archive bundle="$3"
  arch="$(normalize_arch "$2")"
  archive="$(archive_name "$version" "$arch")"
  [ -s "$bundle/release-notes.md" ] || fail "release-notes.md is missing"
  [ -d "$bundle/assets" ] || fail "assets directory is missing"

  local expected="$WORK/expected-assets" actual="$WORK/actual-assets"
  printf '%s\n' "$archive" | LC_ALL=C sort > "$expected"
  find "$bundle/assets" -mindepth 1 -maxdepth 1 -printf '%f\n' | LC_ALL=C sort > "$actual"
  cmp -s "$expected" "$actual" \
    || { diff -u "$expected" "$actual" >&2 || true; fail "bundle contains an unexpected asset set"; }
  [ -s "$bundle/assets/$archive" ] && [ ! -L "$bundle/assets/$archive" ] \
    || fail "release archive must be a nonempty regular file"


  validate_archive_paths "$bundle/assets/$archive"
  local extract="$WORK/extract"
  rm -rf "$extract"
  mkdir -p "$extract"
  tar -xzf "$bundle/assets/$archive" -C "$extract"
  local file
  for file in node-ctl cluster-ctl node-stub-ctl e2b-key-ctl; do
    [ -x "$extract/bin/$file" ] || fail "$archive is missing executable bin/$file"
    check_go_binary "$extract/bin/$file" "$arch"
  done
  python3 -B "${TOOL_ROOT:-$ROOT}/scripts/cluster-native.py" validate --arch "$arch" --root "$extract"
  release_materials_validate "$extract" "$NAME"
  for file in node-ctl cluster-ctl node-stub-ctl e2b-key-ctl; do
    release_materials_validate_go "$extract" "$NAME" "bin/$file"
  done
}

package_release() {
  [ "$#" -eq 3 ] || fail "usage: release.sh package <version> <arch> <output-dir>"
  local version="$1" arch output="$3" archive epoch bin_dir project_sha
  local accelerator_source connector_source sandboxer_source accelerator_version connector_version sandboxer_version
  local accelerator_sha connector_sha sandboxer_sha
  local runtime_source runtime_version runtime_sha
  arch="$(normalize_arch "$2")"
  archive="$(archive_name "$version" "$arch")"
  if [ -z "$output" ] || [ "$output" = / ] || [ "$output" = . ]; then
    fail "unsafe output directory: $output"
  fi
  [ ! -e "$output" ] || fail "output already exists: $output"
  epoch="${SOURCE_DATE_EPOCH:-0}"
  [[ "$epoch" =~ ^[0-9]+$ ]] || fail "SOURCE_DATE_EPOCH must be an integer"

  STAGE="$WORK/stage"
  rm -rf "$STAGE"
  mkdir -p "$STAGE"
  bin_dir="${RELEASE_BIN_DIR:-$ROOT/bin/$arch}"

  accelerator_source="${RELEASE_ACCELERATOR_SOURCE_DIR:-$ROOT/../accelerator}"
  connector_source="${RELEASE_CONNECTOR_SOURCE_DIR:-$ROOT/../connector}"
  sandboxer_source="${RELEASE_SANDBOXER_SOURCE_DIR:-$ROOT/../sandboxer}"
  runtime_source="${RELEASE_GUEST_RUNTIME_SOURCE_DIR:-$ROOT/../guest-runtime}"
  accelerator_version="${RELEASE_ACCELERATOR_VERSION:-${ACCELERATOR_VERSION:-}}"
  connector_version="${RELEASE_CONNECTOR_VERSION:-${CONNECTOR_VERSION:-}}"
  sandboxer_version="${RELEASE_SANDBOXER_VERSION:-${SANDBOXER_VERSION:-}}"
  runtime_version="${RELEASE_GUEST_RUNTIME_VERSION:-${RUNTIME_VERSION:-}}"
  [[ "$accelerator_version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$ ]] \
    || fail "RELEASE_ACCELERATOR_VERSION must identify the selected accelerator release"
  [[ "$connector_version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$ ]] \
    || fail "RELEASE_CONNECTOR_VERSION must identify the selected connector release"
  [[ "$sandboxer_version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$ ]] \
    || fail "RELEASE_SANDBOXER_VERSION must identify the selected sandboxer release"
  [[ "$runtime_version" =~ ^runtime-v[0-9]+\.[0-9]+\.[0-9]+(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$ ]] \
    || fail "RELEASE_GUEST_RUNTIME_VERSION must identify the selected runtime release"
  project_sha="$(release_materials_resolve_git_source "$ROOT" "" orchestrator)"
  local project_version
  project_version="$(release_materials_git_version "$ROOT" "$version" "$project_sha")"
  accelerator_sha="$(release_materials_resolve_git_source "$accelerator_source" \
    "${RELEASE_ACCELERATOR_SOURCE_SHA:-}" accelerator)"
  connector_sha="$(release_materials_resolve_git_source "$connector_source" \
    "${RELEASE_CONNECTOR_SOURCE_SHA:-}" connector)"
  sandboxer_sha="$(release_materials_resolve_git_source "$sandboxer_source" \
    "${RELEASE_SANDBOXER_SOURCE_SHA:-}" sandboxer)"
  runtime_sha="$(release_materials_resolve_git_source "$runtime_source" \
    "${RELEASE_GUEST_RUNTIME_SOURCE_SHA:-}" guest-runtime)"
  copy_file deploy/node-ctl.service deploy/node-ctl.service
  copy_file deploy/node-proxy.service deploy/node-proxy.service
  copy_file deploy/node-telemetry.service deploy/node-telemetry.service
  copy_file deploy/node-telemetry.sysusers.conf deploy/node-telemetry.sysusers.conf
  copy_file deploy/cluster-registry.service deploy/cluster-registry.service
  copy_file deploy/cluster-router.service deploy/cluster-router.service
  copy_file deploy/cluster-placer.service deploy/cluster-placer.service
  copy_file deploy/conductor.example.yaml deploy/conductor.example.yaml
  copy_file deploy/proxy.example.yaml deploy/proxy.example.yaml
  copy_file deploy/telemetry.example.yaml deploy/telemetry.example.yaml
  copy_file deploy/telemetry-fanout.example.yaml deploy/telemetry-fanout.example.yaml
  copy_file deploy/telemetry-prometheus.example.yaml deploy/telemetry-prometheus.example.yaml
  copy_file deploy/telemetry-clickhouse.example.yaml deploy/telemetry-clickhouse.example.yaml
  copy_file deploy/telemetry-query-only.example.yaml deploy/telemetry-query-only.example.yaml
  copy_file deploy/registry.example.yaml deploy/registry.example.yaml
  copy_file deploy/router.example.yaml deploy/router.example.yaml
  copy_file deploy/placer.example.yaml deploy/placer.example.yaml
  local binary
  for binary in node-ctl cluster-ctl node-stub-ctl e2b-key-ctl; do
    copy_executable "$bin_dir/$binary" "bin/$binary"
    check_go_binary "$STAGE/bin/$binary" "$arch"
    release_materials_require_go_revision "$STAGE/bin/$binary" "$project_sha"
  done
  python3 -B "${TOOL_ROOT:-$ROOT}/scripts/cluster-native.py" install --arch "$arch" \
    --root "$bin_dir/cluster-runtime" --output "$STAGE"
  accelerator_version="$(release_materials_git_version "$accelerator_source" "$accelerator_version" "$accelerator_sha")"
  connector_version="$(release_materials_git_version "$connector_source" "$connector_version" "$connector_sha")"
  sandboxer_version="$(release_materials_git_version "$sandboxer_source" "$sandboxer_version" "$sandboxer_sha")"
  runtime_version="$(release_materials_git_version "$runtime_source" "$runtime_version" "$runtime_sha")"
  release_materials_init "$STAGE" "$WORK/materials" "$NAME"
  release_materials_copy_licenses "$ROOT" project
  release_materials_copy_licenses "$accelerator_source" accelerator
  release_materials_copy_licenses "$connector_source" connector
  release_materials_copy_licenses "$sandboxer_source" sandboxer
  release_materials_copy_licenses "$runtime_source" guest-runtime
  release_materials_record_source 'bin/*,deploy/*' orchestrator "$project_version" \
    "https://github.com/kuasar-sandbox/orchestrator/commit/$project_sha" \
    "git:$project_sha" project
  release_materials_record_source 'bin/node-ctl,bin/cluster-ctl,bin/node-stub-ctl' accelerator "$accelerator_version" \
    "https://github.com/kuasar-sandbox/accelerator/commit/$accelerator_sha" \
    "git:$accelerator_sha" accelerator
  release_materials_record_source bin/node-ctl connector "$connector_version" \
    "https://github.com/kuasar-sandbox/connector/commit/$connector_sha" \
    "git:$connector_sha" connector
  release_materials_record_source 'bin/node-ctl,bin/cluster-ctl,bin/node-stub-ctl' sandboxer "$sandboxer_version" \
    "https://github.com/kuasar-sandbox/sandboxer/commit/$sandboxer_sha" \
    "git:$sandboxer_sha" sandboxer
  release_materials_record_source 'bin/node-ctl,bin/cluster-ctl,bin/node-stub-ctl' guest-runtime "$runtime_version" \
    "https://github.com/kuasar-sandbox/guest-runtime/commit/$runtime_sha" \
    "git:$runtime_sha" guest-runtime
  release_materials_add_go_binary "$STAGE/bin/node-ctl" bin/node-ctl
  release_materials_add_go_binary "$STAGE/bin/cluster-ctl" bin/cluster-ctl
  release_materials_add_go_binary "$STAGE/bin/node-stub-ctl" bin/node-stub-ctl
  release_materials_add_go_binary "$STAGE/bin/e2b-key-ctl" bin/e2b-key-ctl
  release_materials_finish

  mkdir -p "$output/assets"
  tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$epoch" \
    --pax-option=delete=atime,delete=ctime -czf "$output/assets/$archive" -C "$STAGE" .
  cat > "$output/release-notes.md" <<EOF
$NAME $version for Linux.

Download the archive for your architecture, verify its native GitHub asset size and digest, then extract it into a Kuasar Sandbox deployment root. Documentation and E2E suites from this exact tag are collected by the aggregate platform release.

Run cluster roles through bin/run-cluster-ctl, which loads the bundled FoundationDB 7.3.77 client and C runtime. Linux x86_64 hosts require AVX. Configure the registry with its FoundationDB cluster file; the archive contains the client runtime and does not install a database server.
EOF
  validate_bundle "$version" "$arch" "$output"
  echo "==> prepared $output for $version"
}

command -v go >/dev/null || fail "go is required"
case "${1:-}" in
  archive-name) shift; [ "$#" -eq 2 ] || fail "usage: release.sh archive-name <version> <arch>"; archive_name "$@" ;;
  package) shift; package_release "$@" ;;
  validate) shift; validate_bundle "$@" ;;
  *) fail "usage: release.sh <archive-name|package|validate> ..." ;;
esac
