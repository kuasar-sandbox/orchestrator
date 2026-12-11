"""Reject stale Runtime accounts while retaining independently owned Holders."""
import unittest

from resource_instances import assert_runtime_retired, validate_clients


class ResourceInstances(unittest.TestCase):
    def row(self, cid="a", role="runtime", sid="first", phase="active", memory=512):
        return dict(client_id=cid * 32, role=role, sandbox_id=sid,
                    phase=phase, allocatable_memory=memory)

    def old(self):
        return dict(client_id="a" * 32, role="runtime", sid="first")

    def test_pause_retains_the_holder_charge_without_a_runtime(self):
        rows = [self.row("b", "holder"), self.row("c", sid="second")]
        validate_clients(rows, ("first", "second"))
        assert_runtime_retired(self.old(), rows)
        self.assertEqual(rows[0]["allocatable_memory"], 512)

    def test_completed_holder_may_already_have_released(self):
        rows = [self.row("c", sid="second")]
        validate_clients(rows, ("first", "second"))
        assert_runtime_retired(self.old(), rows)

    def test_old_cid_cannot_survive_by_zeroing_or_changing_role(self):
        for row in [self.row(memory=0), self.row(phase="retiring", memory=0),
                    self.row(role="holder")]:
            with self.subTest(row=row), self.assertRaises(AssertionError):
                assert_runtime_retired(self.old(), [row])

    def test_drained_pause_cannot_adopt_another_runtime(self):
        with self.assertRaises(AssertionError):
            assert_runtime_retired(self.old(), [self.row("b")])

    def test_inventory_cannot_hide_missing_duplicated_or_unknown_identity(self):
        invalid = [dict(self.row(), client_id=""), dict(self.row(), role="unknown"),
                   dict(self.row(), phase="released"), self.row(sid="foreign")]
        for rows in [[row] for row in invalid] + [[self.row(), self.row()]]:
            with self.subTest(rows=rows), self.assertRaises(AssertionError):
                validate_clients(rows, ("first", "second"))


if __name__ == "__main__":
    unittest.main()
