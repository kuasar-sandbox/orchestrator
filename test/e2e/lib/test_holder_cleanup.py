"""Ownership checks for detached Holder fixture cleanup."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import holder_cleanup


class HolderCleanup(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.work = self.root / "work"
        self.proc = self.root / "proc"
        (self.proc / "sys/kernel/random").mkdir(parents=True)
        (self.proc / "sys/kernel/random/boot_id").write_text("boot")
        self.cid = "a" * 32
        self.path = self.work / "sandbox-resource.sock.leases" / ("client-" + self.cid + ".json")
        self.row = dict(version=2, role="holder", client_id=self.cid, sandbox_id="sandbox",
                        controller_socket=str(self.work / "sandbox-resource.sock"),
                        process=dict(pid=123, start_time=77, boot_id="boot"))
        self.process = self.proc / "123"
        self.process.mkdir()
        self.stat = ["S", *["0"] * 18, "77"]
        (self.process / "stat").write_text("123 (sandbox-ctl) " + " ".join(self.stat))
        self.args = ["/bin/sandbox-ctl", "holder", "--checkpoint-dir",
                     str(self.work / "lib/sandboxes/sandbox/checkpoint"),
                     "--resource-id", self.cid, "--resource-ctl", self.row["controller_socket"]]
        self.write_args()
        (self.process / "cgroup").write_text("0::/sandbox.slice/sandbox-holder.slice/kuasar-holder-" + self.cid + ".scope")

    def write_args(self):
        (self.process / "cmdline").write_bytes(b"\0".join(s.encode() for s in self.args) + b"\0")

    def owned(self, row=None):
        return holder_cleanup.owned_process(self.work, self.path, row or self.row, self.proc)

    def test_selects_exact_owned_process(self):
        self.assertEqual(self.owned(), 123)

    def test_dead_and_reused_processes_are_not_selected(self):
        for field, value in (("boot_id", "other"), ("start_time", 78)):
            row = copy.deepcopy(self.row)
            row["process"][field] = value
            self.assertIsNone(self.owned(row))
        self.stat[0] = "Z"
        (self.process / "stat").write_text("123 (sandbox-ctl) " + " ".join(self.stat))
        self.assertIsNone(self.owned())
        (self.process / "stat").unlink()
        self.assertIsNone(self.owned())

    def test_foreign_or_ambiguous_arguments_preserve_recovery_state(self):
        original = self.args[:]
        for index, value in ((3, str(self.root / "foreign/checkpoint")), (5, "b" * 32),
                             (7, str(self.root / "foreign.sock"))):
            self.args = original[:]
            self.args[index] = value
            self.write_args()
            with self.assertRaises(ValueError):
                self.owned()
        self.args = original + ["--resource-id", self.cid]
        self.write_args()
        with self.assertRaises(ValueError):
            self.owned()

    def test_other_scope_or_lease_is_rejected(self):
        (self.process / "cgroup").write_text("0::/system.slice/foreign.service")
        with self.assertRaises(ValueError):
            self.owned()
        row = dict(self.row, controller_socket="/foreign.sock")
        with self.assertRaises(ValueError):
            self.owned(row)

    def test_empty_or_runtime_only_directory_needs_no_signals(self):
        holder_cleanup.cleanup(self.work)
        self.path.parent.mkdir(parents=True)
        self.path.write_text(json.dumps(dict(self.row, role="runtime")))
        holder_cleanup.cleanup(self.work)


if __name__ == "__main__":
    unittest.main()
