"""Exercise the custom Proxy build and prepared executable handoff without the E2E."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest


SOURCE = (Path(__file__).resolve().parents[3] / "scripts/ci-e2e-build.sh").read_text()


def function(name):
    match = re.search(r"(?ms)^" + name + r"\(\) \{[^\n]*\n.*?^\}", SOURCE)
    if match is None:
        raise AssertionError("missing proxy E2E helper: " + name)
    return match.group()


GO = function("e2e_go")
BUILD_CUSTOM_PROXY = function("build_custom_proxy")
SKIP = next(line for line in SOURCE.splitlines() if line.startswith("skip() {"))
TELEMETRY = SOURCE


class OrchestratorProxyGoSelection(unittest.TestCase):
    def setUp(self):
        self.fixture = tempfile.TemporaryDirectory(prefix="proxy-go-")
        self.addCleanup(self.fixture.cleanup)
        self.root = Path(self.fixture.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.output = self.root / "custom-proxy"
        self.log = self.root / "go.log"

    def fake_go(self, directory, identity, status=0):
        binary = directory / "go"
        directory.mkdir(parents=True, exist_ok=True)
        binary.write_text(
            "#!/bin/sh\n"
            f"printf '%s\\n' '{identity}' \"$GOWORK\" \"$@\" > '{self.log}'\n"
            f"printf '%s\\n' \"$PATH\" \"${{GOROOT-}}\" \"${{GOTOOLCHAIN-}}\" \"${{CGO_ENABLED-}}\" > '{self.root / 'go.env'}'\n"
            f"exit {status}\n"
        )
        binary.chmod(0o755)
        return binary

    def run_build(self, *, path, goroot_marker="unset", command="build_custom_proxy", required="1", extra=None):
        env = {
            **os.environ,
            "PATH": str(path),
            "GOWORK": "off",  # Private synthetic module, independent of the enclosing CI closure.
            "CUSTOM_PROXY_SOURCE_ROOT": str(self.source),
            "CUSTOM_PROXY_BIN": str(self.output),
            "REQUIRE_PROXY": required,
            "WORK": str(self.root),
            "SCRIPT_DIR": str(Path(__file__).resolve().parents[1]),
            "telemetry_source": str(self.source),
            "GOTOOLCHAIN": os.environ.get("GOTOOLCHAIN", "auto"),
        }
        # Each fixture selects its own driver; the outer E2E may carry a Go entry.
        env.pop("KUASAR_E2E_GO", None)
        if goroot_marker == "unset":
            env.pop("GOROOT", None)
        else:
            env["GOROOT"] = str(goroot_marker)
        if extra:
            env.update(extra)
        script = "set -euo pipefail\n" + SKIP + "\n" + GO + "\n" + BUILD_CUSTOM_PROXY + "\n" + command + "\n"
        return subprocess.run(
            ["/bin/bash", "-c", script], env=env, text=True,
            capture_output=True, timeout=90, cwd=self.root,
        )

    def test_preserved_goroot_wins_over_mismatched_root_path(self):
        root_path = self.root / "root-path"
        selected_root = self.root / "selected go with spaces"
        self.fake_go(root_path, "root-path-go")
        selected = self.fake_go(selected_root / "bin", "goroot-go")

        # Reproduce the old root-side plain `go build`: sudo's root PATH wins
        # even though the selected installation's GOROOT remains preserved.
        legacy = subprocess.run(
            ["/bin/bash", "-c", "GOWORK=off go build"],
            env={**os.environ, "PATH": str(root_path), "GOROOT": str(selected_root)},
            text=True, capture_output=True, timeout=5,
        )
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        self.assertEqual(self.log.read_text().splitlines()[0], "root-path-go")

        result = self.run_build(path=root_path, goroot_marker=selected_root)

        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self.log.read_text().splitlines()
        self.assertEqual(lines[0], "goroot-go")
        self.assertEqual(lines[1], "off")
        self.assertEqual(
            lines[2:], ["build", "-o", str(self.output), "./examples/custom-proxy"]
        )
        self.assertNotEqual(selected, root_path / "go")

    def test_explicit_workspace_is_preserved_for_custom_proxy(self):
        selected = self.root / "selected"
        self.fake_go(selected / "bin", "selected-driver")
        workspace = str(self.root / "selected.work")
        result = self.run_build(path=self.root / "empty-path", goroot_marker=selected,
                                extra={"GOWORK": workspace})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().splitlines()[:2], ["selected-driver", workspace])

    def test_unset_or_empty_goroot_falls_back_to_path(self):
        root_path = self.root / "root-path"
        self.fake_go(root_path, "path-go")

        for goroot in ("unset", ""):
            with self.subTest(goroot=goroot):
                self.log.unlink(missing_ok=True)
                result = self.run_build(path=root_path, goroot_marker=goroot)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.log.read_text().splitlines()[0], "path-go")

    def test_missing_go_retains_skip_behavior(self):
        result = self.run_build(path=self.root / "empty-path")

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("go: command not found", result.stderr)
        self.assertIn("REQUIRE_PROXY=1; failing", result.stderr)
        self.assertFalse(self.log.exists())


    def test_invalid_explicit_goroot_never_falls_back(self):
        alternate = self.root / "alternate"
        self.fake_go(alternate, "wrong-driver")
        selected = self.root / "selected"
        for mode in ("missing", "not-executable", "directory"):
            with self.subTest(mode=mode):
                binary = selected / "bin" / "go"
                binary.parent.mkdir(parents=True, exist_ok=True)
                if mode == "not-executable":
                    binary.write_text("#!/bin/sh\nexit 0\n")
                    binary.chmod(0o644)
                elif mode == "directory":
                    binary.unlink()
                    binary.mkdir()
                self.log.unlink(missing_ok=True)
                result = self.run_build(path=alternate, goroot_marker=selected)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(str(binary), result.stderr)
                self.assertIn("REQUIRE_PROXY=1; failing", result.stderr)
                self.assertFalse(self.log.exists(), "invalid explicit root used PATH Go")

    def test_optional_custom_build_failure_keeps_skip_semantics(self):
        result = self.run_build(path=self.root / "empty-path", required="0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("skipping (failed to build examples/custom-proxy)", result.stdout)
        self.assertNotIn("REQUIRE_PROXY=1; failing", result.stderr)

    def telemetry_command(self, marker):
        commands = [line.strip() for line in TELEMETRY.splitlines() if marker in line]
        self.assertEqual(len(commands), 1)
        return commands[0]

    def test_both_sourced_telemetry_builds_use_selected_distribution(self):
        alternate = self.root / "alternate"
        selected = self.root / "selected"
        self.fake_go(alternate, "wrong-driver", 47)
        self.fake_go(selected / "bin", "selected-driver")
        for marker, args in (
            ('test -c -o "$WORK/telemetry.test"', ["test", "-c", "-o", str(self.root / "telemetry.test"), "./internal/telemetry"]),
            ('build -trimpath -o "$WORK/telemetry-grpc-probe"', ["build", "-trimpath", "-o", str(self.root / "telemetry-grpc-probe"), str(Path(__file__).resolve().parents[1] / "telemetryprobe/main.go")]),
        ):
            with self.subTest(marker=marker):
                command = self.telemetry_command(marker)
                result = self.run_build(path=alternate, goroot_marker=selected, command=command)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.log.read_text().splitlines(), ["selected-driver", "off", *args])
                self.assertEqual((self.root / "go.env").read_text().splitlines(),
                    [str(alternate), str(selected), os.environ.get("GOTOOLCHAIN", "auto"), "0"])

    def test_selected_driver_failure_is_not_retried_or_hidden(self):
        alternate = self.root / "alternate"
        selected = self.root / "selected"
        self.fake_go(alternate, "wrong-driver")
        driver = self.fake_go(selected / "bin", "selected-driver", 23)
        driver.write_text(driver.read_text().replace("exit 23", "echo compiler-diagnostic >&2\nexit 23"))
        for command, status in (
            ("build_custom_proxy", 1),
            (self.telemetry_command('test -c -o "$WORK/telemetry.test"'), 23),
            (self.telemetry_command('build -trimpath -o "$WORK/telemetry-grpc-probe"'), 23),
        ):
            with self.subTest(command=command):
                result = self.run_build(path=alternate, goroot_marker=selected, command=command)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertIn("compiler-diagnostic", result.stderr)
                self.assertEqual(self.log.read_text().splitlines()[0], "selected-driver")

    def test_real_go_builds_custom_and_source_free_grpc_probe(self):
        explicit = os.environ.get("GOROOT")
        go = str(Path(explicit) / "bin/go") if explicit else shutil.which("go")
        self.assertTrue(go, "a real Go installation is required")
        # This temporary fixture is outside the selected source workspace.
        root = subprocess.check_output(
            [go, "env", "GOROOT"], cwd=self.root, text=True,
            env={**os.environ, "GOWORK": "off"},
        ).strip()
        alternate = self.root / "alternate"
        self.fake_go(alternate, "wrong-driver", 47)
        main = self.source / "examples/custom-proxy/main.go"
        main.parent.mkdir(parents=True)
        main.write_text('package main\nimport "fmt"\nfunc main() { fmt.Print("coherent-go") }\n')
        (self.source / "go.mod").write_text("module local.example/proxy\ngo 1.22\n")
        result = self.run_build(path=alternate, goroot_marker=root, extra={"CGO_ENABLED": "0"})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(subprocess.check_output([self.output], text=True), "coherent-go")
        # The actual gRPC probe is also compiled by exact-assets, which has no component source.
        result = self.run_build(path=alternate, goroot_marker=root,
            command=self.telemetry_command('build -trimpath -o "$WORK/telemetry-grpc-probe"'))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.root / "telemetry-grpc-probe").is_file())
        self.assertFalse(self.log.exists(), "real builds invoked the mismatched PATH driver")

    def test_declared_wrapper_uses_one_selected_driver_and_preserves_workspace(self):
        owner = Path(__file__).resolve().parents[3]
        driver = self.root / 'selected-go'
        driver.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
            "with open(os.environ['DRIVER_LOG'],'a') as f: f.write(json.dumps({'argv':sys.argv[1:],"
            "'env':{k:os.environ.get(k) for k in ['GOWORK','GOARCH','GOOS','CGO_ENABLED','GOTOOLCHAIN','CC']}})+'\\n')\n"
            "sys.exit(23 if os.environ.get('FAIL_NODE') and './cmd/node-ctl' in sys.argv else 0)\n")
        driver.chmod(0o755)
        alternate = self.root / 'alternate'
        self.fake_go(alternate, 'wrong-path-driver', 47)
        native_log = self.root / 'native-assets.jsonl'
        native_driver = alternate / 'python3'
        native_driver.write_text('#!' + sys.executable + '\nimport json,os,sys\n'
            'if len(sys.argv)>2 and sys.argv[1]=="-B" and sys.argv[2].endswith("/scripts/test_fdb_assets.py"):\n'
            '    with open(os.environ["NATIVE_LOG"],"a") as f: f.write(json.dumps(sys.argv[1:])+"\\n")\n'
            'else: os.execv(sys.executable,[sys.executable,*sys.argv[1:]])\n')
        native_driver.chmod(0o755)
        output = self.root / 'declared'; output.mkdir()
        log = self.root / 'driver.jsonl'
        env = dict(os.environ, KUASAR_E2E_GO=str(driver), GOROOT=str(self.root/'invalid-goroot'),
                   PATH=str(alternate)+os.pathsep+os.environ['PATH'], DRIVER_LOG=str(log),
                   GOWORK=str(self.root/'fixed.work'), GOTOOLCHAIN='local', CC='preserved-cc',
                   NATIVE_LOG=str(native_log))
        wrapper = owner / 'scripts/build-e2e-helpers.sh'
        for arch, goarch in [('x86_64','amd64'),('aarch64','arm64')]:
            with self.subTest(arch=arch):
                if log.exists(): log.unlink()
                result = subprocess.run(['bash',str(wrapper),arch,str(output)],cwd=owner,env=env,text=True,capture_output=True)
                self.assertEqual(result.returncode,0,result.stderr)
                rows = [json.loads(line) for line in log.read_text().splitlines()]
                self.assertEqual(len(rows),8)
                self.assertEqual([r['env']['GOWORK'] for r in rows],[env['GOWORK']]*8)
                for row in rows:
                    self.assertEqual(row['env'],dict(GOWORK=row['env']['GOWORK'],GOARCH=goarch,GOOS='linux',
                                                     CGO_ENABLED='0',GOTOOLCHAIN='local',CC='preserved-cc'))
                self.assertEqual(rows[2]['argv'],['-C',str(owner),'test','-c','-trimpath','-o',str(output/'node-ctl-runner-test'),'./cmd/node-ctl'])
                for row, name, package in zip(rows[3:],
                        ['nodelink-fault-relay', 'proxy-lifecycle', 'proxy-lifecycle-target', 'node-ctl-inplace-target', 'custom-proxy-inplace-target'],
                        ['./test/e2e/nodelink-fault-relay', './test/e2e/proxy-lifecycle', './test/e2e/proxy-lifecycle', './cmd/node-ctl', './examples/custom-proxy'], strict=True):
                    self.assertEqual(row['argv'][:4], ['-C', str(owner), 'build', '-trimpath'])
                    self.assertEqual(row['argv'][-3:], ['-o', str(output/name), package])
                self.assertIn('-X main.buildIdentity=target', rows[5]['argv'])
                self.assertIn('-buildid=orchestrator-node-ctl-inplace-target', rows[6]['argv'])
                self.assertIn('-buildid=orchestrator-inplace-target', rows[7]['argv'])
                self.assertEqual(json.loads(native_log.read_text().splitlines()[-1]),
                    ['-B', str(owner/'scripts/test_fdb_assets.py'), '--arch', arch, '--output', str(output)])
        # Named selections retain the same admitted Go driver/workspace and
        # must not enter the unrelated native database preparation command.
        log.unlink(); native_log.unlink()
        result = subprocess.run(['bash', str(wrapper), 'x86_64', str(output),
                                 'custom-proxy', 'telemetry-grpc-probe'],
                                cwd=owner, env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in log.read_text().splitlines()]
        self.assertEqual(len(rows), 2)
        self.assertEqual([row['env']['GOWORK'] for row in rows], [env['GOWORK']]*2)
        self.assertFalse(native_log.exists())
        selected_root = self.root / 'selected-root'
        (selected_root/'bin').mkdir(parents=True)
        shutil.copy2(driver,selected_root/'bin/go')
        goroot_env=dict(env,GOROOT=str(selected_root)); goroot_env.pop('KUASAR_E2E_GO')
        log.unlink()
        result=subprocess.run(['bash',str(wrapper),'x86_64',str(output)],cwd=owner,
                              env=goroot_env,text=True,capture_output=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(len(log.read_text().splitlines()),8)
        log.unlink()
        result = subprocess.run(['bash',str(wrapper),'x86_64',str(output)],cwd=owner,
                                env=dict(env,FAIL_NODE='1'),text=True,capture_output=True)
        self.assertEqual(result.returncode,23,result.stderr)
        self.assertEqual(len(log.read_text().splitlines()),3)
        self.assertFalse(self.log.exists(),'selected driver failure fell back to PATH')

    def test_carried_go_entry_wins_after_sudo_path_reset(self):
        selected = self.fake_go(self.root / "chosen", "carried-go")
        alternate = self.root / "secure"
        self.fake_go(alternate, "wrong-system-go", 47)
        result = self.run_build(path=alternate, extra={"KUASAR_E2E_GO": str(selected)})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().splitlines()[0], "carried-go")

    def test_helper_is_wired_to_runtime_callers(self):
        self.assertIn("fixtures) build_custom_proxy; build_telemetry_grpc", SOURCE)
        self.assertIn("source) build_telemetry_netns", SOURCE)
        self.assertIn('"${KUASAR_E2E_GO:-${GOROOT:+$GOROOT/bin/}go}" "$@"', GO)
        self.assertNotIn("GOTOOLCHAIN=local", GO)


class SourceJournalContract(unittest.TestCase):
    def test_journal_helper_gate_does_not_invoke_go(self):
        entry = Path(__file__).resolve().parents[2] / "source/journal_contract.sh"
        with tempfile.TemporaryDirectory() as temporary:
            tools = Path(temporary)
            (tools / "go").write_text("#!/bin/sh\nexit 97\n")
            (tools / "go").chmod(0o755)
            result = subprocess.run(["bash", str(entry)], text=True, capture_output=True,
                                    env={**os.environ, "PATH": str(tools) + os.pathsep + os.environ["PATH"],
                                         "REQUIRE_PROXY": "1", "GOROOT": "/missing-source-toolchain"})
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("journal source contract: OK", result.stdout)


class PreparedCustomProxy(unittest.TestCase):
    def test_missing_grpc_probe_is_rejected_before_heavy_prerequisites(self):
        entry = Path(__file__).resolve().parents[1] / "cases/telemetry.guest.sh"
        source = entry.read_text()
        preflight = source[source.index("fail() {"):source.index("NATIVE_USAGE_ENABLED=")]
        env = {**os.environ, "REQUIRE_PROXY": "1"}
        env.pop("TELEMETRY_GRPC_PROBE_BIN", None)
        result = subprocess.run(["bash", "-c", "set -euo pipefail\n" + preflight],
                                env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("TELEMETRY_GRPC_PROBE_BIN", result.stderr)
        self.assertIn("prepared", result.stderr)

    def test_prepared_bytes_are_installed_for_the_runtime_user(self):
        source = Path(__file__).with_name("proxy_guest.sh").read_text()
        setup = re.search(r"(?ms)^install_prepared_proxy\(\) \{\n.*?^\}", source).group()
        setup += "\ninstall_prepared_proxy\n"
        with tempfile.TemporaryDirectory(prefix="proxy-owner-") as temporary:
            root = Path(temporary)
            prepared = root / "prepared proxy"
            contents = b"#!/bin/sh\nprintf 'prepared-proxy\\n'\n"
            prepared.write_bytes(contents)
            prepared.chmod(0o555)
            # A root run reproduces hosted CI's unprivileged prepare -> sudo E2E.
            if os.geteuid() == 0:
                os.chown(prepared, 65534, 65534)
            original = prepared.stat()
            for artifact in ("0", "1"):
                with self.subTest(artifact=artifact):
                    work = root / ("work-" + artifact)
                    work.mkdir(mode=0o700)
                    result = subprocess.run(
                        ["bash", "-c", "set -euo pipefail\nskip() { exit 1; }\n" + setup
                         + '\nprintf "%s\\n" "$CUSTOM_PROXY_BIN"'],
                        env={**os.environ, "WORK": str(work), "CUSTOM_PROXY_BIN": str(prepared),
                             "KUASAR_ARTIFACT_E2E": artifact},
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    installed = Path(result.stdout.strip())
                    self.assertEqual(installed.parent, work)
                    self.assertEqual(installed.stat().st_uid, os.geteuid())
                    self.assertEqual(installed.stat().st_mode & 0o777, 0o700)
                    self.assertEqual(installed.read_bytes(), contents)
                    self.assertEqual(prepared.read_bytes(), contents)
                    self.assertEqual(subprocess.check_output([installed], text=True), "prepared-proxy\n")
                    current = prepared.stat()
                    self.assertEqual(
                        (current.st_ino, current.st_uid, current.st_gid, current.st_mode, current.st_mtime_ns),
                        (original.st_ino, original.st_uid, original.st_gid, original.st_mode, original.st_mtime_ns),
                    )


class TelemetrySourceExecution(unittest.TestCase):
    def run_probe(self, host, uid, status=0):
        root = Path(__file__).resolve().parents[3]
        source = subprocess.check_output(
            [sys.executable, "-B", str(root / "test/source/source_gate.py")],
            cwd=root, text=True, timeout=5,
        )
        start = source.index("bash scripts/ci-e2e-build.sh source ")
        commands = source[start:]
        with tempfile.TemporaryDirectory(prefix="source-netns-") as temporary:
            work = Path(temporary)
            tools = work / "tools"
            tools.mkdir()
            for name, value in (("uname", host), ("id", uid)):
                path = tools / name
                path.write_text("#!/bin/sh\nprintf '%s\\n' " + value + "\n")
                path.chmod(0o755)
            sudo_log = work / "sudo.log"
            sudo = tools / "sudo"
            sudo.write_text(
                "#!" + sys.executable + "\nimport os, sys\nfrom pathlib import Path\n"
                + f"Path({str(sudo_log)!r}).write_text('called')\n"
                + ("sys.exit(127)\n" if uid == "0" else
                   "assert sys.argv[1] == '-n'\nos.execvp(sys.argv[2], sys.argv[2:])\n")
            )
            sudo.chmod(0o755)
            go = tools / "go"
            go.write_text(
                "#!" + sys.executable + "\nimport json, os, sys\nfrom pathlib import Path\n"
                "assert sys.argv[1:3] == ['test', '-c']\n"
                "output = Path(sys.argv[sys.argv.index('-o') + 1])\n"
                + f"probe = '#!{sys.executable}\\nimport json, os, sys\\n'\n"
                "probe += 'print(json.dumps({\"goarch\": ' + repr(os.environ['GOARCH'])"
                " + ', \"required\": os.environ.get(\"REQUIRE_TELEMETRY_NETNS\"), \"args\": sys.argv[1:]}))\\n'\n"
                + f"probe += 'sys.exit({status})\\n'\n"
                "output.write_text(probe)\noutput.chmod(0o755)\n"
            )
            go.chmod(0o755)
            result = subprocess.run(["bash", "-c", "set -euo pipefail\n" + commands],
                cwd=root, env={**os.environ, "work": str(work), "KUASAR_E2E_GO": str(go),
                               "PATH": str(tools) + os.pathsep + os.environ["PATH"]},
                text=True, capture_output=True, timeout=5)
            return result, sudo_log.exists()

    def test_probe_uses_native_architecture_and_only_needed_sudo(self):
        for host, arch in (("x86_64", "amd64"), ("aarch64", "arm64")):
            for uid in ("0", "1001"):
                with self.subTest(host=host, uid=uid):
                    result, used_sudo = self.run_probe(host, uid)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(used_sudo, uid != "0")
                    self.assertEqual(json.loads(result.stdout), {
                        "goarch": arch, "required": "1",
                        "args": ["-test.v", "-test.timeout=90s", "-test.run=^TestOTLPProxyNetNS"],
                    })

    def test_required_probe_failure_propagates(self):
        result, _ = self.run_probe("x86_64", "1001", 73)
        self.assertEqual(result.returncode, 73, result.stderr)


if __name__ == "__main__":
    unittest.main()
