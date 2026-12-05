"""Exercise failure output without starting nodes or using real credentials."""
import ast
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / "source" / "cluster_stub.sh"
SOURCE = SCRIPT.read_text()
CANARY = "fixture-capability-must-not-enter-ci-diagnostics"


class ClusterStubDiagnostics(unittest.TestCase):
    def test_daemon_output_stays_private_while_the_process_runs(self):
        redirects = re.findall(r'>(?:[^\n]*tee[^\n]*|"\$WORK/(?:registry-\$i|placer-\$i|node-stub|router)\.log" 2>&1 &)', SOURCE)
        self.assertEqual(len(redirects), 4)
        self.assertNotIn("tee ", SOURCE)
        with tempfile.TemporaryDirectory() as directory:
            for redirect in redirects:
                result = subprocess.run(["bash", "-c",
                    'set -euo pipefail\numask 077\nWORK=$1\ni=1\n'
                    + '(printf "%s\\n" "$2"; printf "%s\\n" "$2" >&2) '
                    + redirect + '\nwait\n', "_", directory, CANARY],
                    text=True, capture_output=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn(CANARY, result.stdout + result.stderr)
            logs = list(Path(directory).glob("*.log"))
            self.assertEqual(len(logs), 4)
            for log in logs:
                self.assertEqual(log.read_text(), (CANARY + "\n") * 2)
                self.assertEqual(log.stat().st_mode & 0o777, 0o600)

    def test_source_build_precedes_private_umask(self):
        mask_position = SOURCE.index("\numask 077\n")
        self.assertLess(SOURCE.rindex("\nbuild_cluster_stub_binaries\n"), mask_position)
        self.assertNotIn("make -C", SOURCE)
        self.assertIn("go build -trimpath", SOURCE)
        self.assertLess(mask_position, SOURCE.index('WORK="$(mktemp -d)"'))


    def test_failure_withholds_private_file_contents(self):
        function = re.search(r"(?ms)^fail\(\) \{\n.*?^\}", SOURCE).group()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("create.body", "nodes.json", "node.log"):
                (root / name).write_text(CANARY + "\n")
            environment = dict(os.environ, WORK=directory, ADMIN="")
            result = subprocess.run(
                ["bash", "-c", "set -euo pipefail\n" + function + "\nfail expected-failure"],
                env=environment, text=True, capture_output=True, timeout=10,
            )
            self.assertEqual(result.returncode, 1)
            self.assertNotIn(CANARY, result.stdout + result.stderr)
            for name in ("create.body", "nodes.json", "node.log"):
                self.assertIn(name, result.stderr)
                self.assertEqual((root / name).read_text(), CANARY + "\n")
            self.assertIn("CLUSTER_STUB_KEEP_WORK=1", result.stderr)

    def test_assertions_never_format_observed_values(self):
        assertions = 0
        for line in SOURCE.splitlines():
            if not line.lstrip().startswith("assert "):
                continue
            node = ast.parse(line.strip()).body[0]
            self.assertIsInstance(node, ast.Assert)
            if node.msg is not None:
                self.assertIsInstance(node.msg, ast.Constant)
                self.assertIsInstance(node.msg.value, str)
            assertions += 1
        self.assertGreater(assertions, 50)
        self.assertNotIn("$(cat", SOURCE)
        self.assertIn("\numask 077\n", SOURCE)

    def test_exit_diagnostics_never_format_observed_values(self):
        for line in SOURCE.splitlines():
            if not line.lstrip().startswith("raise SystemExit("):
                continue
            node = ast.parse(line.strip()).body[0]
            self.assertIsInstance(node, ast.Raise)
            self.assertEqual(len(node.exc.args), 1)
            self.assertIsInstance(node.exc.args[0], ast.Constant)
            self.assertIsInstance(node.exc.args[0].value, str)

    def test_create_contract_failures_do_not_print_capabilities(self):
        function = SOURCE.split("sandbox_credentials() {", 1)[1].split("\nPY\n}", 1)[0]
        program = function.split("<<'PY'\n", 1)[1]
        cases = (
            {"routeKey": "wrong", "envdAccessToken": CANARY},
            {"routeKey": "expected", "envdAccessToken": CANARY, "sandboxID": "fixture-sid"},
        )
        for case in cases:
            with self.subTest(case=case["routeKey"]), tempfile.TemporaryDirectory() as directory:
                response = Path(directory) / "response.json"
                response.write_text(json.dumps(case))
                result = subprocess.run(
                    ["python3", "-", str(response), "expected"], input=program,
                    text=True, capture_output=True, timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("AssertionError", result.stderr)
                self.assertNotIn(CANARY, result.stdout + result.stderr)

    def test_exec_contract_failure_does_not_print_capability(self):
        section = SOURCE.split('python3 - "$WORK/exec-session1.response" "$WORK/exec-session1.headers"', 1)[1]
        program = section.split("\n", 1)[1].split("\nPY\n", 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            response = Path(directory) / "response.json"
            headers = Path(directory) / "headers"
            response.write_text(json.dumps({"execAccessToken": CANARY, "unexpected": True}))
            headers.write_text("cache-control: no-store\n")
            result = subprocess.run(
                ["python3", "-", str(response), str(headers)], input=program,
                text=True, capture_output=True, timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("AssertionError", result.stderr)
            self.assertNotIn(CANARY, result.stdout + result.stderr)


class ClusterStubAuthObservations(unittest.TestCase):
    def observation(self, commands, hits):
        # Execute the fixture's real observation function against controlled
        # admin responses; do not duplicate its filtering implementation.
        import io
        import types
        section = SOURCE.split('step "checking invalid exec KAT rejection at Router and node data endpoint"', 1)[1]
        program = section.split("<<'PY'", 1)[1].split("\nPY\n", 1)[0]
        program = program[program.index("\nimport ") + 1:]
        function = next(node for node in ast.parse(program).body
                        if isinstance(node, ast.FunctionDef) and node.name == "observations")
        responses = {"http://fixture/v1/commands": commands,
                     "http://fixture/v1/data-hits": hits}
        def urlopen(url, timeout):
            self.assertEqual(timeout, 2)
            return io.StringIO(json.dumps(responses[url]))
        namespace = {"json": json, "admin": "http://fixture",
                     "urllib": types.SimpleNamespace(request=types.SimpleNamespace(urlopen=urlopen))}
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(SCRIPT), "exec"), namespace)
        return namespace["observations"]()

    def test_background_group_reads_do_not_impersonate_rejected_exec(self):
        before = [{"kind": "create", "sid": "existing"}, {"kind": "group_put"}]
        after = before + [{"kind": "group_get"} for _ in range(10)]
        self.assertEqual(self.observation(before, []), self.observation(after, []))

    def test_every_write_lifecycle_and_unknown_command_remains_visible(self):
        before = [{"kind": "create", "sid": "existing"}]
        for kind in ("group_put", "create", "connect", "exec_session", "delete",
                     "reboot", "unknown-command", None):
            with self.subTest(kind=kind):
                after = before + [{"kind": kind}]
                self.assertNotEqual(self.observation(before, []), self.observation(after, []))

    def test_group_read_addressed_to_a_sandbox_remains_visible(self):
        self.assertNotEqual(self.observation([], []),
                            self.observation([{"kind": "group_get", "sid": "target"}], []))

    def test_any_data_plane_hit_remains_visible(self):
        self.assertNotEqual(self.observation([], []),
                            self.observation([], [{"path": "/unexpected"}]))


if __name__ == "__main__":
    unittest.main()
