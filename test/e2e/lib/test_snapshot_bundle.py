"""Exercise the shipped portable Bundle graph assertions without KVM."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile


CASE = Path(__file__).resolve().parents[1] / "cases" / "orchestrator.snapshot.sh"
# Execute the actual E2E assertions, not separately maintained approximations.
def shipped_assertion(marker):
    body = CASE.read_text().split("<<'" + marker + "'", 1)[1].split("\n" + marker + "\n", 1)[0]
    return body[body.index("\nimport ") + 1:]


PARSER = shipped_assertion("PY_BUNDLE_B")
A, B, H, PUBLIC, BASE, LOWER = (char * 64 for char in "abcdef")


def ref(key):
    return "manifest://" + key


def located(key):
    return "file://" + key + ".bundle@manifest:" + key + "@location:bundle"


class SnapshotBundleGraph(unittest.TestCase):
    def validate(self, refs=None, suffix=None, extra_cfg=None, root_ref=None,
                 root_members=None, missing_root=False, parser=PARSER, annotation=""):
        if refs is None:
            refs = [ref(BASE), ref(LOWER)]
        if suffix is None:
            suffix = [ref(BASE), ref(LOWER)]
        if root_ref is None:
            root_ref = located(PUBLIC)
        if root_members is None:
            root_members = ["manifest/" + PUBLIC]
        cfg = {"FromRefs": refs, **(extra_cfg or {})}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            current, parent = (root / name for name in ("b.json", "a.json"))
            current.write_text(json.dumps(cfg))
            parent.write_text(json.dumps({"FromRefs": suffix}))
            carriers = [(A, ["manifest/" + A])]
            if not missing_root:
                carriers.append((PUBLIC, root_members))
            for key, names in carriers:
                with zipfile.ZipFile(root / (key + ".bundle"), "w") as archive:
                    for name in names:
                        archive.writestr(name, b"fixture")
            return subprocess.run(
                [sys.executable, "-", str(current), str(parent), str(root), root_ref + annotation, A, B],
                input=parser, text=True, capture_output=True, timeout=5)

    def assert_rejected(self, diagnostic, **kwargs):
        result = self.validate(**kwargs)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(diagnostic, result.stderr)

    def test_cumulative_memory_has_its_own_exact_carrier(self):
        result = self.validate()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_manifest_prefetch_key_uses_the_carrier_identity(self):
        source = CASE.read_text()
        start = source.index('PORTABLE_W_KEY=')
        end = source.index('# After paused cleanup', start)
        script = ('set -euo pipefail; fail() { exit 1; }; PORTABLE_W_REF=$1;\n'
                  + source[start:end] + '\nprintf "%s" "$PORTABLE_W_KEY"')
        for suffix in ("", "@runtime:runtime.bundle:digest:" + "1" * 64):
            result = subprocess.run(["bash", "-c", script, "fixture", ref(PUBLIC) + suffix],
                                    text=True, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, PUBLIC)
        for invalid in ("manifest://" + "g" * 64, "manifest://" + PUBLIC + "/extra", located(PUBLIC)):
            result = subprocess.run(["bash", "-c", script, "fixture", invalid],
                                    text=True, capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)

    def test_bundle_delivery_retains_new_local_snapshot_and_sandbox(self):
        annotation = "@runtime:runtime.bundle:digest:" + "1" * 64
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / "config.json"
            cfg.write_text('{"FromRefs":[]}')
            for marker in ("PY_BUNDLE_LOCAL_B", "PY_BUNDLE_LOCAL_C"):
                parser = shipped_assertion(marker)
                for scheme in ("digest", "hmac"):
                    old_s = f"file://{A}.snapshot@{scheme}:{A}"
                    new_s = f"file://{B}.snapshot@{scheme}:{B}"
                    old_e = f"file://{BASE}.sandbox@{scheme}:{BASE}"
                    new_e = f"file://{LOWER}.sandbox@{scheme}:{LOWER}"

                    def run(snapshot, sandbox, previous=old_s):
                        before = ["paused", "snapshot", previous, old_e, ""]
                        after = ["paused", "snapshot", snapshot, sandbox, ""]
                        return subprocess.run([sys.executable, "-", str(cfg), str(cfg),
                                               json.dumps(before), json.dumps(after), B],
                                              input=parser, text=True, capture_output=True, timeout=5)

                    with self.subTest(marker=marker, scheme=scheme):
                        for suffix in ("", annotation):
                            result = run(new_s + suffix, new_e)
                            self.assertEqual(result.returncode, 0, result.stderr)
                        # Runtime metadata alone cannot stand in for a new S.
                        self.assertNotEqual(run(new_s + annotation, new_e, previous=new_s).returncode, 0)
                        self.assertNotEqual(run(new_s, old_e).returncode, 0)
                        self.assertNotEqual(run(f"file://{B}.bundle@manifest:{B}", new_e).returncode, 0)
                        self.assertNotEqual(run(new_s, f"file://{LOWER}.bundle@manifest:{LOWER}").returncode, 0)

    def test_runtime_declaration_does_not_change_root_identity(self):
        annotation = "@runtime:sandbox-runtime.bundle:digest:" + "1" * 64
        for parser in (PARSER, shipped_assertion("PY_BUNDLE")):
            with self.subTest(parser=parser[:50]):
                result = self.validate(parser=parser, annotation=annotation)
                self.assertEqual(result.returncode, 0, result.stderr)
                result = self.validate(parser=parser, annotation=annotation,
                                       refs=[located(PUBLIC), ref(BASE), ref(LOWER)])
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("want inherited baseline", result.stderr)

    def test_full_local_snapshot_cannot_impersonate_portable_root(self):
        for key in (A, B):
            with self.subTest(key=key):
                self.assert_rejected("reused a full local Snapshot", root_ref=located(key))

    def test_cumulative_root_without_external_baseline(self):
        result = self.validate(refs=[], suffix=[])
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_missing_portable_root_cannot_be_masked_by_original_a(self):
        self.assert_rejected("exact single-root carrier", root_members=["manifest/" + A])
        self.assert_rejected("FileNotFoundError", missing_root=True)

    def test_named_publication_keeps_single_root_carriers(self):
        self.assert_rejected("exact single-root carrier", root_members=["manifest/" + PUBLIC, "manifest/" + A])
        self.assert_rejected("exact single-root carrier", root_members=["manifest/" + PUBLIC, "manifest/" + H])

    def test_external_refs_entry_is_rejected_even_when_all_manifests_exist(self):
        self.assert_rejected("unexpectedly retained external Bundle locations", root_members=[
            "manifest/" + PUBLIC, "bundle/refs"])

    def test_missing_baseline_and_extra_local_history_are_rejected(self):
        for refs in ([], [ref(BASE)], [located(H), ref(BASE), ref(LOWER)]):
            with self.subTest(refs=refs):
                self.assert_rejected("want inherited baseline", refs=refs)

    def test_inherited_suffix_cannot_change_or_reorder(self):
        for refs in ([ref(LOWER), ref(BASE)], [ref(A), ref(LOWER)]):
            with self.subTest(refs=refs):
                self.assert_rejected("want inherited baseline", refs=refs)

    def test_root_must_be_a_canonical_selector_at_the_published_location(self):
        for root_ref in ("file:///old.bundle@manifest:" + H, "manifest://" + "g" * 64,
                        ref(H), located(H).replace("location:bundle", "location:other"),
                        located(H).replace(H + ".bundle", A + ".bundle"), ""):
            with self.subTest(root_ref=root_ref):
                self.assert_rejected("not a canonical published Bundle selector", root_ref=root_ref)

    def test_self_reference_is_rejected_even_with_a_matching_member(self):
        self.assert_rejected("references its own root", root_ref=located(BASE))

    def test_physical_selectors_cannot_hide_in_nested_configuration(self):
        self.assert_rejected("physical Bundle selectors leaked", extra_cfg={
            "Nested": {"values": ["file:///old.bundle@manifest:" + A]}})

    def test_published_disk_selectors_are_allowed(self):
        result = self.validate(extra_cfg={"Boot": {"Root": {"Base": located("1" * 64)}}})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_fixed_runtime_digest_ref_is_not_a_bundle_manifest_selector(self):
        result = self.validate(extra_cfg={"Boot": {"RuntimeRef": "file://sandbox-runtime.bundle@digest:" + A}})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_c_composition_requires_new_root_and_single_root_carrier(self):
        parser = shipped_assertion("PY_BUNDLE")
        result = self.validate(parser=parser)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_rejected("portable identity", parser=parser, root_ref=located(A))
        self.assert_rejected("separate single-root", parser=parser, root_members=["manifest/" + PUBLIC, "manifest/" + A])


if __name__ == "__main__":
    unittest.main()
