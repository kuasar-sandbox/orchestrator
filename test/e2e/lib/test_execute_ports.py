"""Exercise the actual shell allocator with controlled and real sockets."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parent
PORT_NAMES = ("PORT", "PROXY_PORT", "STORE_PORT", "ZOT_PORT", "MMDS_PORT")
CONTROLLED_SOCKET = """
import json, os
ports = iter(json.loads(os.environ["TEST_PORT_SEQUENCE"]))
bound = set()
class socket:
    def __init__(self):
        self.port = None
    def bind(self, address):
        assert address == ("127.0.0.1", 0), address
        self.port = next(ports)
        assert self.port not in bound, "candidate is already bound"
        bound.add(self.port)
    def getsockname(self):
        return ("127.0.0.1", self.port)
    def close(self):
        bound.discard(self.port)
    def __enter__(self):
        return self
    def __exit__(self, *args):
        self.close()
"""


class ExecutePortTest(unittest.TestCase):
    def run_shell(self, commands, preset=None, candidates=tuple(range(41000, 41006))):
        with tempfile.TemporaryDirectory() as directory:
            env = os.environ.copy()
            for name in PORT_NAMES:
                env[name] = ""
            env.pop("PYTHONPATH", None)
            env.update(preset or {})
            env["EXECUTE_NETWORK"] = str(ROOT / "execute_network.sh")
            if candidates is not None:
                Path(directory, "socket.py").write_text(CONTROLLED_SOCKET)
                env["PYTHONPATH"] = directory
                env["TEST_PORT_SEQUENCE"] = json.dumps(candidates)
            result = subprocess.run(
                ["bash", "-c", 'set -euo pipefail\n. "$EXECUTE_NETWORK"\n'
                 + "export -n " + " ".join(PORT_NAMES) + "\n" + commands],
                env=env, text=True, capture_output=True, timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout.splitlines()

    def choose_api_and_proxy(self, preset=None, candidates=tuple(range(41000, 41006))):
        # Use the fixture's unchanged override branches, without starting its
        # KVM/systemd/network resources. Each shell substitution starts a new
        # allocator and receives the same controlled candidate sequence.
        lines = (ROOT / "execute_env.sh").read_text().splitlines()
        selection = [line for line in lines
                     if line.startswith(('[ -n "$PORT" ]', '[ -n "$PROXY_PORT" ]'))]
        self.assertEqual(len(selection), 2)
        commands = "\n".join(selection) + '\nprintf "%s\\n" "$PORT" "$PROXY_PORT"'
        return self.run_shell(commands, preset, candidates)

    def test_two_automatic_ports_are_distinct(self):
        self.assertEqual(self.choose_api_and_proxy(), ["41000", "41001"])

    def test_either_explicit_port_is_preserved_and_excluded(self):
        for name in ("PORT", "PROXY_PORT"):
            with self.subTest(explicit=name):
                ports = self.choose_api_and_proxy({name: "41000"})
                self.assertEqual(dict(zip(PORT_NAMES, ports))[name], "41000")
                self.assertEqual(set(ports), {"41000", "41001"})

    def test_explicit_equal_ports_are_not_silently_reassigned(self):
        self.assertEqual(
            self.choose_api_and_proxy({"PORT": "41000", "PROXY_PORT": "41000"}, []),
            ["41000", "41000"],
        )

    def test_each_selected_fixture_port_is_excluded(self):
        for name in PORT_NAMES:
            with self.subTest(selected=name):
                self.assertEqual(self.run_shell("free_port", {name: "41000"}), ["41001"])

    def test_all_selected_ports_are_excluded(self):
        preset = {name: str(41000 + i) for i, name in enumerate(PORT_NAMES)}
        self.assertEqual(self.run_shell("free_port", preset), ["41005"])

    def test_consecutive_real_socket_choices_are_distinct(self):
        commands = "\n".join(f'{name}="$(free_port)"' for name in PORT_NAMES)
        commands += '\nNEXT_PORT="$(free_port)"\nprintf "%s\\n" '
        commands += " ".join(f'"${name}"' for name in (*PORT_NAMES, "NEXT_PORT"))
        ports = [int(value) for value in self.run_shell(commands, candidates=None)]
        self.assertEqual(len(ports), 6)
        self.assertEqual(len(set(ports)), 6)
        self.assertTrue(all(0 < value <= 65535 for value in ports))


if __name__ == "__main__":
    unittest.main()
