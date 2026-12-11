"""Identity checks for real resource-client observations in execute cases."""
import re


def validate_clients(rows, sandboxes):
    seen = set()
    for row in rows:
        cid = row.get("client_id", "")
        assert re.fullmatch(r"[0-9a-f]{32}", cid), "missing or invalid client identity"
        assert cid not in seen, "duplicate client identity"
        seen.add(cid)
        assert row["sandbox_id"] in sandboxes, "unexpected resource consumer"
        assert row.get("role") in ("runtime", "holder"), "unknown resource client role"
        assert row.get("phase") in ("pending", "active", "retiring", "ended"), "invalid live account phase"
        assert row["allocatable_memory"] >= 0, "negative client reservation"


def assert_runtime_retired(old, rows):
    assert old["role"] == "runtime", "release proof must identify a Runtime"
    assert all(row["client_id"] != old["client_id"] for row in rows), "old Runtime account still present"
    # During drained Pause, no successor Runtime is allowed. Same-SID Holders
    # retain their own explicit charge until completion; they are not the VMM.
    assert all(row["sandbox_id"] != old["sid"] or row["role"] == "holder" for row in rows), "unexpected Runtime after Pause"
