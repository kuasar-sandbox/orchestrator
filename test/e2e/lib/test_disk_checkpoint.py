"""Offline checks for Checkpoint E2E evidence: artifacts, allocation and argv."""
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tarfile
import tempfile
import unittest
from unittest import mock
import zipfile

import disk_checkpoint


ROOT = Path(__file__).resolve().parent
IDENTITY = "01929e61-2a24-7abc-8def-1234567890ab"


class DiskCheckpoint(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="checkpoint-observation-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.database = self.root / "node.db"
        self.checkpoint = self.root / "checkpoint"
        self.checkpoint.mkdir()
        self.artifact = self.checkpoint / ("a" * 64 + ".sandbox")
        self.reference = "file://" + self.artifact.name + "@digest:" + "b" * 64
        with sqlite3.connect(self.database) as db:
            db.execute("create table sandboxes(id text, state text, base_dir text, resume_source_kind text, resume_source_ref text, resume_sandbox_ref text)")
            db.execute("insert into sandboxes values(?, ?, ?, ?, ?, ?)",
                       ("sandbox", "paused", str(self.root), "sandbox", self.reference, ""))

    def artifact_payload(self, checkpoint=None, extra=(), *, sparse=False, prefix=0, pax_size=True, reverse=False,
                         extents=None, stored_adjustment=0, carrier_extra=(), entries=None):
        if checkpoint is None:
            checkpoint = {"version": 1, "checkpoint_id": IDENTITY,
                          "root": {"diff_id": "root"}, "disks": [{"name": "data", "diff_id": "data"}]}
        payload = io.BytesIO()
        with zipfile.ZipFile(payload, "w") as archive:
            # ZipInfo's fixed default timestamp keeps rebuilt fixture bytes identical.
            if entries is None:
                entries = [("sandbox.runtime.cfg", b"fixture runtime config"),
                           ("checkpoint.json", json.dumps(checkpoint))]
            for name, content in entries:
                archive.writestr(zipfile.ZipInfo(name), content)
            for name in extra:
                archive.writestr(zipfile.ZipInfo(name), b"unexpected")
        body = payload.getvalue()
        with tarfile.open(self.artifact, "w") as carrier:
            member = tarfile.TarInfo("sandbox")
            if sparse:
                # Match accelerator/pkg/tarstream/write.go: a sorted PAX header
                # with both physical path/size and GNU sparse logical metadata.
                # Keep a real digest-marker body after the payload so an offset
                # error cannot accidentally succeed by finding the zero trailer.
                logical_size = prefix + len(body)
                data = body
                if extents is None:
                    extents = [(prefix, len(body)), (logical_size, 0)]
                elif extents == "many":
                    extents = [(index * 8192, 4096) for index in range(80)]
                    extents += [(prefix, len(body)), (logical_size, 0)]
                    data = b"\0" * (80 * 4096) + body
                sparse_map = (str(len(extents)) + "\n" + "".join(
                    f"{offset}\n{size}\n" for offset, size in extents)).encode()
                sparse_map += b"\0" * (-len(sparse_map) % 512)
                packed = sparse_map + data
                member.name = "GNUSparseFile.0/sandbox"
                headers = {"GNU.sparse.major": "1", "GNU.sparse.minor": "0",
                           "GNU.sparse.name": "sandbox", "GNU.sparse.realsize": str(logical_size),
                           "KUASAR.payload.size": str(prefix), "KUASAR.presence": "1",
                           "path": member.name}
                if pax_size:
                    headers["size"] = str(len(packed) + stored_adjustment)
                member.pax_headers = dict(sorted(headers.items(), reverse=reverse))
                member.size = len(packed)
                carrier.addfile(member, io.BytesIO(packed))
                marker = tarfile.TarInfo(".kuasar.digest." + "d" * 64)
                marker.size = 40
                carrier.addfile(marker, io.BytesIO(b"\0" * 8 + b"d" * 32))
            else:
                member.size = len(body)
                carrier.addfile(member, io.BytesIO(body))
            for name in carrier_extra:
                carrier.addfile(tarfile.TarInfo(name))
        return checkpoint

    def memory_entries(self):
        descriptor = {"version": 1, "checkpoint_id": IDENTITY, "memory_id": "memory-one",
                      "size": 8192, "map_ref": "file://memory.map@digest:" + "d" * 64,
                      "parents": ["file:///checkpoint/previous.snapshot@digest:" + "c" * 64],
                      "working_set": True}
        return descriptor, [("config.json", "{}"), ("state.json", "{}"),
                            ("snapshot.cfg", "{}"), ("memory.checkpoint.json", json.dumps(descriptor))]

    def test_memory_descriptor_reads_canonical_sparse_carrier(self):
        descriptor, entries = self.memory_entries()
        for prefix in (0, 8 << 30):
            with self.subTest(prefix=prefix):
                self.artifact_payload(entries=entries, sparse=True, prefix=prefix)
                # A large logical sparse prefix must not be materialized merely
                # to inspect metadata; the real digest-marker member follows it.
                self.assertLess(self.artifact.stat().st_size, 1 << 16)
                self.assertEqual(disk_checkpoint.memory_descriptor(self.artifact), descriptor)

    def test_memory_descriptor_rejects_missing_metadata(self):
        _, entries = self.memory_entries()
        for missing, _ in entries:
            with self.subTest(missing=missing):
                self.artifact_payload(entries=[entry for entry in entries if entry[0] != missing], sparse=True)
                with self.assertRaises(AssertionError):
                    disk_checkpoint.memory_descriptor(self.artifact)

    def test_memory_descriptor_rejects_duplicate_metadata(self):
        descriptor, entries = self.memory_entries()
        duplicate = ("memory.checkpoint.json", json.dumps({**descriptor, "memory_id": "other-memory"}))
        with self.assertWarns(UserWarning):
            self.artifact_payload(entries=entries + [duplicate], sparse=True)
        with self.assertRaises(AssertionError):
            disk_checkpoint.memory_descriptor(self.artifact)

    def test_memory_descriptor_rejects_malformed_or_unsupported_metadata(self):
        _, entries = self.memory_entries()
        for body, error in (("invalid json", json.JSONDecodeError), ("{}", KeyError),
                            ('{"version":2}', AssertionError)):
            with self.subTest(body=body):
                self.artifact_payload(entries=entries[:-1] + [("memory.checkpoint.json", body)], sparse=True)
                with self.assertRaises(error):
                    disk_checkpoint.memory_descriptor(self.artifact)

    def unified_attempt(self, memory="memory-unified"):
        descriptor = {"version": 1, "checkpoint_id": IDENTITY, "memory_id": memory}
        frozen = {"captured": True, "descriptor": descriptor,
                  "capture": {"run": {"sandbox_id": "sandbox", "run_id": "run-0"}},
                  "snapshot_ref": "file://snapshot", "sandbox_ref": self.reference,
                  "source_client_id": "runtime-0"}
        record = {"version": 1, "id": memory, "owner": "holder-0", "complete": False,
                  "execution_retired": True, "origin": {"kind": "memfd", "descriptor": frozen}}
        path = self.checkpoint / ".holder" / (disk_checkpoint.hashlib.sha256(memory.encode()).hexdigest() + ".json")
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(record))
        return record, path

    def test_unified_descriptor_uses_memory_identity_without_legacy_map(self):
        descriptor = {"version": 2, "memory_id": "memory-unified"}
        _, entries = self.memory_entries()
        self.artifact_payload(entries=entries[:-1] + [("memory.checkpoint.json", json.dumps(descriptor))], sparse=True)
        self.assertEqual(disk_checkpoint.memory_descriptor(self.artifact), descriptor)

    def test_unified_details_resolve_exact_memory_object(self):
        record, path = self.unified_attempt()
        details = record["origin"]["descriptor"]["descriptor"]
        details.update(parents=["file://previous.snapshot"], working_set=True)
        path.write_text(json.dumps(record))
        self.unified_attempt("other-memory")
        descriptor = {"version": 2, "memory_id": record["id"]}
        _, entries = self.memory_entries()
        self.artifact_payload(entries=entries[:-1] + [("memory.checkpoint.json", json.dumps(descriptor))])
        self.assertEqual(disk_checkpoint.memory_details(self.artifact), details)
        path.unlink()
        with self.assertRaisesRegex(AssertionError, "ambiguous or missing"):
            disk_checkpoint.memory_details(self.artifact)

    def test_unified_record_selects_exact_content_not_latest_hint(self):
        record, _ = self.unified_attempt()
        self.unified_attempt("another-memory")
        (self.checkpoint / "current-memory.json").write_text("invalid legacy hint")
        actual = disk_checkpoint.memory_record(self.checkpoint, {"memory_id": record["id"]})
        self.assertEqual(actual["memory_id"], record["id"])
        self.assertEqual(actual["holder_cid"], "holder-0")
        self.assertNotIn("ram_released", actual)
        with self.assertRaisesRegex(AssertionError, "ambiguous or missing"):
            disk_checkpoint.memory_record(self.checkpoint, checkpoint_id=IDENTITY)

    def test_unified_collection_observes_completion_and_actual_deletion(self):
        record, path = self.unified_attempt()
        old = self.checkpoint / "obsolete.sandbox"
        old.touch()
        observations = []
        def advance(_):
            observations.append(old.exists())
            if len(observations) == 1:
                path.write_text(json.dumps({**record, "complete": True}))
            else:
                old.unlink()
        with mock.patch.object(disk_checkpoint.time, "sleep", side_effect=advance):
            result = disk_checkpoint.wait_memory_collected(self.checkpoint, record["id"], [old])
        self.assertEqual(observations, [True, True])
        self.assertNotIn("ram_released", result["initial"])
        self.assertTrue(result["final"]["file_ready"])
        self.assertEqual(result["final"]["remaining"], [])

    def memory_attempt(self, *, memory="memory-one", epoch=1, legacy=False):
        locator = {"checkpoint_id": IDENTITY, "memory_id": memory, "epoch": epoch}
        digest = disk_checkpoint.hashlib.sha256(IDENTITY.encode()).hexdigest()
        path = self.checkpoint / "memory" / (digest + ".json") if legacy else self.checkpoint / "memory" / digest / (memory + ".json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(locator))
        return locator, path

    def test_memory_collection_waits_for_release_and_actual_deletion(self):
        locator, path = self.memory_attempt()
        (self.checkpoint / "current-memory.json").write_text(json.dumps(locator))
        record = {**locator, "committed": True, "runtime_retired": True}
        path.write_text(json.dumps(record))
        old = self.checkpoint / "obsolete.sandbox"
        old.touch()
        observations = []
        def advance(_):
            observations.append(old.exists())
            if len(observations) == 1:
                path.write_text(json.dumps({**record, "file_ready": True, "ram_released": True}))
            else:
                old.unlink()
        with mock.patch.object(disk_checkpoint.time, "sleep", side_effect=advance):
            result = disk_checkpoint.wait_memory_collected(self.checkpoint, locator["memory_id"], [old])
        self.assertEqual(observations, [True, True])
        self.assertFalse(result["initial"]["ram_released"])
        self.assertEqual(result["final"]["remaining"], [])

    def test_memory_collection_never_accepts_another_attempt_or_deletes_garbage(self):
        locator, path = self.memory_attempt()
        (self.checkpoint / "current-memory.json").write_text(json.dumps(locator))
        path.write_text(json.dumps({**locator, "committed": True, "runtime_retired": True,
                                    "file_ready": True, "ram_released": True}))
        old = self.checkpoint / "obsolete.sandbox"
        old.touch()
        with self.assertRaises(AssertionError):
            disk_checkpoint.wait_memory_collected(self.checkpoint, "another-memory", [old], timeout=0)
        with self.assertRaisesRegex(AssertionError, "GC did not finish"):
            disk_checkpoint.wait_memory_collected(self.checkpoint, locator["memory_id"], [old], timeout=0)
        self.assertTrue(old.exists())

    def test_artifact_collection_waits_for_actual_deletion(self):
        self.artifact_payload()
        expected = disk_checkpoint.local_metadata(self.database, "sandbox")
        old = self.checkpoint / "obsolete.sandbox"
        old.touch()
        observations = []
        def advance(_):
            observations.append(old.exists())
            if len(observations) == 2:
                old.unlink()
        with mock.patch.object(disk_checkpoint.time, "sleep", side_effect=advance):
            result = disk_checkpoint.wait_artifact_collected(self.database, "sandbox", expected, old)
        self.assertEqual(observations, [True, True])
        self.assertTrue(result["initially_present"] and result["removed"])
        self.assertEqual(disk_checkpoint.local_metadata(self.database, "sandbox"), expected)

    def test_artifact_collection_times_out_without_removing_files(self):
        self.artifact_payload()
        expected = disk_checkpoint.local_metadata(self.database, "sandbox")
        old = self.checkpoint / "obsolete.sandbox"
        for symlink in (False, True):
            with self.subTest(symlink=symlink):
                if symlink:
                    old.symlink_to(self.checkpoint / "missing")
                else:
                    old.touch()
                with self.assertRaisesRegex(AssertionError, "obsolete E was not selectively cleaned"):
                    disk_checkpoint.wait_artifact_collected(self.database, "sandbox", expected, old, timeout=0)
                self.assertTrue(os.path.lexists(old))
                self.assertTrue(self.artifact.is_file())
                old.unlink()

    def test_artifact_collection_rejects_source_change_even_after_deletion(self):
        self.artifact_payload()
        expected = disk_checkpoint.local_metadata(self.database, "sandbox")
        old = self.checkpoint / "obsolete.sandbox"
        old.touch()
        def advance(_):
            old.unlink()
            with sqlite3.connect(self.database) as db:
                db.execute("update sandboxes set state='running'")
        with mock.patch.object(disk_checkpoint.time, "sleep", side_effect=advance):
            with self.assertRaises(AssertionError):
                disk_checkpoint.wait_artifact_collected(self.database, "sandbox", expected, old)

    def test_artifact_collection_rejects_loss_of_retained_source(self):
        self.artifact_payload()
        expected = disk_checkpoint.local_metadata(self.database, "sandbox")
        old = self.checkpoint / "obsolete.sandbox"
        self.artifact.unlink()
        with self.assertRaises(FileNotFoundError):
            disk_checkpoint.wait_artifact_collected(self.database, "sandbox", expected, old, timeout=0)

    def test_memory_record_uses_exact_current_attempt_not_latest_or_legacy(self):
        locator, path = self.memory_attempt()
        self.memory_attempt(memory="memory-newer", epoch=2)
        self.memory_attempt(memory="legacy-other", epoch=3, legacy=True)
        (self.checkpoint / "current-memory.json").write_text(json.dumps(locator))
        self.assertEqual(disk_checkpoint.memory_record(self.checkpoint), locator)
        # Polling a captured locator must not switch to a subsequently published
        # attempt when the current pointer advances.
        (self.checkpoint / "current-memory.json").write_text(json.dumps(
            {"checkpoint_id": IDENTITY, "memory_id": "memory-newer", "epoch": 2}))
        self.assertEqual(disk_checkpoint.memory_record(self.checkpoint, locator), locator)

    def test_memory_record_reads_legacy_only_for_the_exact_locator(self):
        locator, path = self.memory_attempt(legacy=True)
        self.assertEqual(disk_checkpoint.memory_record(self.checkpoint, locator), locator)
        for field, value in (("checkpoint_id", "another-checkpoint"), ("memory_id", "another-memory"), ("epoch", 2), ("epoch", True)):
            changed = {**locator, field: value}
            path.write_text(json.dumps(changed))
            with self.subTest(field=field), self.assertRaises(AssertionError):
                disk_checkpoint.memory_record(self.checkpoint, locator)
        path.unlink()
        with self.assertRaises(FileNotFoundError):
            disk_checkpoint.memory_record(self.checkpoint, locator)

    def test_memory_record_rejects_present_invalid_attempt_without_legacy_fallback(self):
        locator, path = self.memory_attempt()
        self.memory_attempt(legacy=True)
        for field, value in (("checkpoint_id", "another-checkpoint"), ("memory_id", "another-memory"), ("epoch", 2), ("epoch", True)):
            path.write_text(json.dumps({**locator, field: value}))
            with self.subTest(field=field), self.assertRaises(AssertionError):
                disk_checkpoint.memory_record(self.checkpoint, locator)
        path.write_text("invalid json")
        with self.assertRaises(json.JSONDecodeError):
            disk_checkpoint.memory_record(self.checkpoint, locator)

    def test_memory_record_rejects_invalid_locator_before_opening_attempt(self):
        locator, path = self.memory_attempt()
        for field, value in (("memory_id", "../memory-one"), ("memory_id", "back\\\\slash"),
                             ("memory_id", "."), ("memory_id", ""), ("checkpoint_id", ""),
                             ("epoch", 0), ("epoch", True), ("epoch", "1"), ("epoch", 1 << 64)):
            with self.subTest(field=field, value=value), self.assertRaises(AssertionError):
                disk_checkpoint.memory_record(self.checkpoint, {**locator, field: value})


    def test_group_metadata_requires_generation_and_holder(self):
        valid = {"version": 3, "checkpoint_id": IDENTITY, "generation": "a" * 32,
                 "holder": "b" * 32, "root": {"diff_id": "root"}, "disks": []}
        self.artifact_payload(valid)
        self.assertEqual(disk_checkpoint.local_metadata(self.database, "sandbox"),
                         {**valid, "artifact": str(self.artifact)})
        for field, value in (("version", 4), ("generation", ""), ("generation", "A" * 32),
                             ("generation", "a" * 31), ("holder", ""), ("holder", "../escape"),
                             ("holder", "x" * 129)):
            with self.subTest(field=field, value=value):
                self.artifact_payload({**valid, field: value})
                with self.assertRaises(AssertionError):
                    disk_checkpoint.local_metadata(self.database, "sandbox")
        for version in (1, 2):
            with self.subTest(version=version):
                self.artifact_payload({**valid, "version": version})
                with self.assertRaises(AssertionError):
                    disk_checkpoint.local_metadata(self.database, "sandbox")
                legacy = {key: value for key, value in valid.items() if key not in ("generation", "holder")}
                legacy["version"] = version
                self.artifact_payload(legacy)
                self.assertEqual(disk_checkpoint.local_metadata(self.database, "sandbox")["version"], version)

    def cumulative_attempt(self):
        record, record_path = self.unified_attempt()
        descriptor = record["origin"]["descriptor"]["descriptor"]
        descriptor["size"] = 8192
        record["origin"]["descriptor"]["versioned"] = True
        record["evidence"] = {"version": 1, "memory_id": record["id"], "checkpoint_id": IDENTITY,
                              "diff_id": "memory-diff", "generation": 2, "size": 8192, "base_id": "baseline"}
        record["local_ref"] = "@kuasar.memory." + record["id"]
        relative = "memory/diffs/memory-diff.diff"
        record["versions"] = [{"path": relative, "diff_id": "memory-diff", "checkpoint_id": IDENTITY}]
        (self.checkpoint / relative).parent.mkdir(parents=True)
        (self.checkpoint / relative).touch()
        _, entries = self.memory_entries()
        self.artifact_payload(entries=entries[:-1] + [
            ("memory.checkpoint.json", json.dumps({"version": 2, "memory_id": record["id"]}))])
        record_path.write_text(json.dumps(record))
        return record, record_path

    def test_cumulative_version_waits_for_exact_local_evidence(self):
        record, record_path = self.cumulative_attempt()
        def complete(_):
            record_path.write_text(json.dumps({**record, "complete": True}))
        with mock.patch.object(disk_checkpoint.time, "sleep", side_effect=complete) as sleep:
            result = disk_checkpoint.memory_version(self.artifact)
        sleep.assert_called_once()
        self.assertEqual(result["version"], record["evidence"])
        self.assertEqual(result["descriptor"], record["origin"]["descriptor"]["descriptor"])
        # Bundle observations bind to the exact physical selector, including
        # when the database carries additional runtime scheduling metadata.
        bundle = self.checkpoint / ("c" * 64 + ".bundle")
        bundle.touch()
        record["origin"]["descriptor"]["snapshot_ref"] = "file://" + bundle.name + "@manifest:" + bundle.stem + "@runtime:runtime"
        record_path.write_text(json.dumps({**record, "complete": True}))
        self.assertEqual(disk_checkpoint.memory_version(bundle), result)
        record["origin"]["descriptor"]["snapshot_ref"] = "file://other.bundle@manifest:" + bundle.stem
        record_path.write_text(json.dumps(record))
        with self.assertRaises(AssertionError):
            disk_checkpoint.memory_version(bundle)

    def test_cumulative_version_rejects_mismatched_evidence(self):
        record, record_path = self.cumulative_attempt()
        record["complete"] = True
        for field, value in (("version", 2), ("memory_id", "other"), ("checkpoint_id", "other"),
                             ("generation", 0), ("size", 4096), ("base_id", ""), ("diff_id", "../escape")):
            with self.subTest(field=field):
                changed = {**record, "evidence": {**record["evidence"], field: value}}
                record_path.write_text(json.dumps(changed))
                with self.assertRaises(AssertionError):
                    disk_checkpoint.memory_version(self.artifact)
        for field, value in (("versions", []), ("local_ref", "file://other"), ("deleted", True)):
            with self.subTest(field=field):
                record_path.write_text(json.dumps({**record, field: value}))
                with self.assertRaises(AssertionError):
                    disk_checkpoint.memory_version(self.artifact)
        record_path.write_text(json.dumps(record))
        (self.checkpoint / "memory/diffs/memory-diff.diff").unlink()
        with self.assertRaises(AssertionError):
            disk_checkpoint.memory_version(self.artifact)

    def test_artifact_payload_is_stable_across_zip_clock_boundary(self):
        with mock.patch("zipfile.time.localtime", return_value=(2026, 1, 1, 0, 0, 0, 3, 1, -1)):
            self.artifact_payload()
        before = self.artifact.read_bytes()
        with mock.patch("zipfile.time.localtime", return_value=(2026, 1, 1, 0, 0, 2, 3, 1, -1)):
            self.artifact_payload()
        self.assertEqual(before, self.artifact.read_bytes())

    def test_reads_sparse_carrier_with_physical_pax_size_and_digest_tail(self):
        for prefix in (0, 16384, 8 << 30):
            for pax_size in (False, True):
                for reverse in (False, True):
                    with self.subTest(prefix=prefix, pax_size=pax_size, reverse=reverse):
                        expected = self.artifact_payload(sparse=True, prefix=prefix,
                                                         pax_size=pax_size, reverse=reverse)
                        actual = disk_checkpoint.local_metadata(self.database, "sandbox")
                        self.assertEqual(actual, {**expected, "artifact": str(self.artifact)})
                        with tarfile.open(self.artifact, tarinfo=disk_checkpoint._CheckpointTarInfo) as carrier:
                            members = carrier.getmembers()
                            self.assertEqual([m.name for m in members],
                                             ["sandbox", ".kuasar.digest." + "d" * 64])
                            self.assertEqual(carrier.extractfile(members[-1]).read(),
                                             b"\0" * 8 + b"d" * 32)

    def test_sparse_reader_agrees_with_gnu_tar_for_multiblock_map(self):
        expected = self.artifact_payload(sparse=True, prefix=1 << 20, extents="many")
        self.assertEqual(disk_checkpoint.local_metadata(self.database, "sandbox"),
                         {**expected, "artifact": str(self.artifact)})
        listing = subprocess.check_output(["tar", "-tf", str(self.artifact)], text=True)
        self.assertEqual(listing.splitlines(), ["sandbox", ".kuasar.digest." + "d" * 64])
        extracted = subprocess.check_output(["tar", "-xOf", str(self.artifact), "sandbox"])
        with tarfile.open(self.artifact, tarinfo=disk_checkpoint._CheckpointTarInfo) as carrier:
            self.assertEqual(carrier.extractfile("sandbox").read(), extracted)

    def test_sparse_reader_rejects_inconsistent_map_size_and_extra_payloads(self):
        for adjustment in (-1, 1, 512):
            self.artifact_payload(sparse=True, stored_adjustment=adjustment)
            with self.subTest(adjustment=adjustment), self.assertRaises(tarfile.ReadError):
                disk_checkpoint.artifact_content(self.artifact)
        for extents in ([(0, -1)], [(1, 1), (0, 1)], [(1 << 30, 1)]):
            self.artifact_payload(sparse=True, extents=extents)
            with self.subTest(extents=extents), self.assertRaises(tarfile.ReadError):
                disk_checkpoint.artifact_content(self.artifact)
        for name in ("unexpected", "sandbox", ""):
            self.artifact_payload(sparse=True, carrier_extra=[name])
            with self.subTest(name=name), self.assertRaises(AssertionError):
                disk_checkpoint.artifact_content(self.artifact)

    def test_reads_local_snapshot_companion_and_sandbox_artifact(self):
        expected = self.artifact_payload()
        for kind in ("sandbox", "snapshot"):
            with self.subTest(kind=kind), sqlite3.connect(self.database) as db:
                db.execute("update sandboxes set resume_source_kind=?, resume_source_ref=?, resume_sandbox_ref=?",
                           (kind, self.reference if kind == "sandbox" else "file://s.snapshot@digest:" + "c" * 64,
                            self.reference if kind == "snapshot" else ""))
            actual = disk_checkpoint.local_metadata(self.database, "sandbox")
            self.assertEqual(actual, {**expected, "artifact": str(self.artifact)})

    def test_rejects_non_checkpoint_members_and_unsafe_or_duplicate_diff_ids(self):
        for extra in (("root.ext4",), ("ordinary-sandbox.cfg",)):
            self.artifact_payload(extra=extra)
            with self.assertRaises(AssertionError):
                disk_checkpoint.local_metadata(self.database, "sandbox")
        for bad in ("root", "../escape", "..", "back\\slash", ""):
            payload = self.artifact_payload()
            payload["disks"][0]["diff_id"] = bad
            self.artifact_payload(payload)
            with self.subTest(diff_id=bad), self.assertRaises(AssertionError):
                disk_checkpoint.local_metadata(self.database, "sandbox")

    def test_requires_canonical_v7_and_a_paused_local_capture(self):
        for identity in (IDENTITY.upper(), IDENTITY.replace("-7abc-", "-4abc-"), "not-a-uuid"):
            payload = self.artifact_payload()
            payload["checkpoint_id"] = identity
            self.artifact_payload(payload)
            with self.subTest(identity=identity), self.assertRaises((ValueError, AssertionError)):
                disk_checkpoint.local_metadata(self.database, "sandbox")
        self.artifact_payload()
        for state, kind, ref in (("running", "sandbox", self.reference),
                                 ("paused", "other", self.reference),
                                 ("paused", "sandbox", "manifest://" + "a" * 64),
                                 ("paused", "sandbox", "file://../escape.sandbox@digest:" + "a" * 64)):
            with sqlite3.connect(self.database) as db:
                db.execute("update sandboxes set state=?, resume_source_kind=?, resume_source_ref=?", (state, kind, ref))
            with self.subTest(state=state, kind=kind, ref=ref), self.assertRaises(AssertionError):
                disk_checkpoint.local_metadata(self.database, "sandbox")

    def test_fence_ids_are_fresh_canonical_v7(self):
        identities = [disk_checkpoint.fresh_checkpoint_id() for _ in range(3)]
        self.assertEqual(len(set(identities)), len(identities))
        for identity in identities:
            self.assertEqual(disk_checkpoint.checkpoint_id(identity), identity)

    def test_fence_state_detects_original_artifact_or_resume_source_changes(self):
        self.artifact_payload()
        metadata = self.root / "original.json"
        metadata.write_text(json.dumps(disk_checkpoint.local_metadata(self.database, "sandbox")))
        with self.assertRaises(AssertionError):
            disk_checkpoint.fence_state(self.database, "sandbox", metadata)
        with sqlite3.connect(self.database) as db:
            db.execute("update sandboxes set state='running'")
        before = disk_checkpoint.fence_state(self.database, "sandbox", metadata)
        self.assertEqual(before, disk_checkpoint.fence_state(self.database, "sandbox", metadata))
        self.artifact.write_bytes(b"replaced original")
        self.assertNotEqual(before, disk_checkpoint.fence_state(self.database, "sandbox", metadata))
        self.artifact_payload()
        self.assertEqual(before, disk_checkpoint.fence_state(self.database, "sandbox", metadata))
        with sqlite3.connect(self.database) as db:
            db.execute("update sandboxes set resume_source_ref='unexpected replacement'")
        self.assertNotEqual(before, disk_checkpoint.fence_state(self.database, "sandbox", metadata))

    def test_fence_requires_new_artifact_same_disks_and_exact_held_refs(self):
        self.artifact_payload()
        original = disk_checkpoint.local_metadata(self.database, "sandbox")
        metadata, report_path, held_path = (self.root / name for name in ("original.json", "report.json", "held.json"))
        metadata.write_text(json.dumps(original))
        identity = disk_checkpoint.fresh_checkpoint_id()
        new_path = self.checkpoint / ("c" * 64 + ".sandbox")
        report = {"checkpointId": identity, "sandboxRef": "file://" + new_path.name + "@digest:" + "d" * 64, "removedRefs": []}
        fresh = [{"diff_id": diff_id, "id": identity} for diff_id in ("root", "data")]
        held = [{"diff_id": diff_id, "id": IDENTITY} for diff_id in ("root", "data")] + fresh

        def prepare():
            payload = {key: value for key, value in original.items() if key != "artifact"}
            payload["checkpoint_id"] = identity
            current = self.artifact
            self.artifact = new_path
            try:
                self.artifact_payload(payload)
            finally:
                self.artifact = current
            report_path.write_text(json.dumps(report))
            held_path.write_text(json.dumps(held))

        def validate():
            return disk_checkpoint.fence_refs(metadata, report_path, held_path, self.checkpoint, identity)

        prepare()
        self.assertEqual(validate(), fresh)
        baseline_path = self.root / "baseline.json"
        retained = [{"diff_id": diff_id, "id": disk_checkpoint.fresh_checkpoint_id()} for diff_id in ("root", "data")]
        baseline = held[:-len(fresh)] + retained
        baseline_path.write_text(json.dumps(baseline))
        held_path.write_text(json.dumps(baseline + fresh))
        self.assertEqual(disk_checkpoint.fence_refs(metadata, report_path, held_path, self.checkpoint, identity, baseline_path), fresh)
        for changed in (held, baseline + fresh + [retained[0]]):
            held_path.write_text(json.dumps(changed))
            with self.subTest(retained=changed), self.assertRaises(AssertionError):
                disk_checkpoint.fence_refs(metadata, report_path, held_path, self.checkpoint, identity, baseline_path)
        for changed in (retained, baseline + [fresh[0]], baseline + [{"diff_id": "other", "id": IDENTITY}]):
            baseline_path.write_text(json.dumps(changed))
            held_path.write_text(json.dumps(changed + fresh))
            with self.subTest(baseline=changed), self.assertRaises(AssertionError):
                disk_checkpoint.fence_refs(metadata, report_path, held_path, self.checkpoint, identity, baseline_path)
        prepare()
        for changed in (held[1:], held + [held[0]], [*held[:-1], {"diff_id": "other", "id": identity}]):
            held_path.write_text(json.dumps(changed))
            with self.subTest(held=changed), self.assertRaises(AssertionError):
                validate()
        for changed in ({**report, "checkpointId": original["checkpoint_id"]},
                        {**report, "removedRefs": [self.reference]},
                        {**report, "sandboxRef": self.reference},
                        {**report, "unexpected": True}):
            prepare()
            report_path.write_text(json.dumps(changed))
            with self.subTest(report=changed), self.assertRaises(AssertionError):
                validate()
        for key, value in (("checkpoint_id", IDENTITY), ("root", {"diff_id": "other"})):
            prepare()
            payload = {name: entry for name, entry in original.items() if name != "artifact"}
            payload["checkpoint_id"] = identity
            payload[key] = value
            current, self.artifact = self.artifact, new_path
            try:
                self.artifact_payload(payload)
            finally:
                self.artifact = current
            with self.subTest(payload=payload), self.assertRaises(AssertionError):
                validate()

    def test_allocated_bytes_distinguish_sparse_size_and_preserve_inode(self):
        disk = self.checkpoint / "root.diff"
        with disk.open("wb") as stream:
            stream.truncate(4 * 1024 * 1024)
        before = disk_checkpoint.disk_state(self.checkpoint)[0]
        with disk.open("r+b") as stream:
            stream.write(os.urandom(128 * 1024))
            stream.flush()
            os.fsync(stream.fileno())
        after = disk_checkpoint.disk_state(self.checkpoint)[0]
        self.assertEqual(before["inode"], after["inode"])
        self.assertEqual(before["logical_file_bytes"], after["logical_file_bytes"])
        self.assertGreaterEqual(after["allocated_bytes"] - before["allocated_bytes"], 128 * 1024)
        self.assertLess(after["allocated_bytes"], after["logical_file_bytes"])
        disk.unlink()
        disk.symlink_to(self.artifact)
        self.artifact.touch()
        with self.assertRaises(AssertionError):
            disk_checkpoint.disk_state(self.checkpoint)

    def test_tree_allocation_deduplicates_hardlinks_and_excludes_symlinks(self):
        source = self.checkpoint / "root.overlay"
        source.write_bytes(os.urandom(128 * 1024))
        os.link(source, self.checkpoint / "alias.overlay")
        (self.checkpoint / "external").symlink_to(self.root)
        result = disk_checkpoint.tree_allocation(self.checkpoint)
        self.assertEqual(result["files"], 1)
        self.assertEqual(result["logical_file_bytes"], source.stat().st_size)
        self.assertEqual(result["allocated_bytes"], source.stat().st_blocks * 512)

    def test_live_root_requires_runtime_reference_to_the_derived_diff(self):
        directory = self.checkpoint / "diffs"
        directory.mkdir()
        disk = directory / ("a" * 32 + ".diff")
        disk.write_bytes(b"fixture")
        run = self.root.parent / (self.root.name + "-run")
        with self.assertRaisesRegex(AssertionError, "no open reference"):
            disk_checkpoint.live_root_disk(self.root, run, [os.getpid()])
        with disk.open("rb"):
            with self.assertRaisesRegex(AssertionError, "no open reference"):
                disk_checkpoint.live_root_disk(self.root, run, [os.getpid()])
        with disk.open("r+b"):
            result = disk_checkpoint.live_root_disk(self.root, run, [os.getpid()])
            self.assertEqual(result["path"], str(disk))
            self.assertEqual(result["runtime_references"][0]["pid"], os.getpid())
            legacy = self.root / "sandbox.overlay.diff"
            legacy.write_bytes(b"legacy")
            with self.assertRaisesRegex(AssertionError, "outside the checkpoint layout"):
                disk_checkpoint.live_root_disk(self.root, run, [os.getpid()])
            legacy.unlink()
            with self.assertRaises(AssertionError):
                disk_checkpoint.live_root_disk(self.root, self.root / "run", [os.getpid()])
        disk.rename(directory / "arbitrary.diff")
        with self.assertRaises(AssertionError):
            disk_checkpoint.live_root_disk(self.root, run, [os.getpid()])

    def test_live_root_rejects_a_symlinked_diff_directory(self):
        directory = self.checkpoint / "diffs"
        external = self.root / "external"
        external.mkdir()
        directory.symlink_to(external, target_is_directory=True)
        with self.assertRaises(AssertionError):
            disk_checkpoint.live_root_disk(self.root, self.root.parent / "run", [os.getpid()])

    def test_exact_capture_gate_checks_uuid_and_every_remaining_argument(self):
        log = self.root / "capture.jsonl"
        for command in ("snapshot", "export"):
            expected = ["checkpoint", "create", "--json", "--path-id", "fixture"]
            if command == "snapshot":
                expected += ["--mode", "local"]
            expected.append("--snapshot=" + str(command == "snapshot").lower())
            env = {**os.environ, "SNAPSHOT_ARGV_LOG": str(log), "EXPORT_ARGV_LOG": str(log)}
            def check(args):
                log.write_text(json.dumps(args) + "\n")
                return subprocess.run(["bash", "-c", 'source "$1"; shift; "$@"', "fixture",
                                       str(ROOT / "execute_artifact.sh"), "assert_" + command + "_argv", "0", *expected],
                                      env=env, capture_output=True, text=True, timeout=5)
            correct = [*expected, "--checkpoint", IDENTITY]
            passed = check(correct)
            self.assertEqual(passed.returncode, 0, passed.stderr)
            if command == "export":
                self.assertNotEqual(check(correct + ["--mode", "local"]).returncode, 0)
            for wrong in (expected, correct + ["--unexpected"], correct + ["--checkpoint", IDENTITY],
                          [*expected, "--checkpoint", IDENTITY.upper()],
                          [*expected, "--checkpoint", IDENTITY.replace("-7abc-", "-4abc-")]):
                with self.subTest(command=command, args=wrong):
                    self.assertNotEqual(check(wrong).returncode, 0)


if __name__ == "__main__":
    unittest.main()
