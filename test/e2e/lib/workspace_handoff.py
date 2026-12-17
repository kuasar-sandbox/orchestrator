"""Exercise workspace handoff through the node API on a real Guest."""
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import urlencode

port, domain, bin_dir, proxy, out_dir = sys.argv[1:]
bin_dir = Path(bin_dir)
key = os.environ["E2B_API_KEY"]
root_ref = ("manifest://" + os.environ["WORKSPACE_IMAGE_ROOT"]).encode()
image = "bare-img-" + base64.urlsafe_b64encode(root_ref).decode().rstrip("=")
mounts = [{"path": "/data", "subpath": "project"}, {"path": "/output", "subpath": "results"}]
live = set()
samples = []
metrics_file = Path(out_dir, "workspace-timings-named.jsonl" if os.environ.get("WORKSPACE_NAMED_PARENT") else "workspace-timings.jsonl")


def request(method, path, body=None, *, status=200, headers=None, allow_missing=False):
    origin = http.client.HTTPConnection("127.0.0.1", int(port), timeout=180)
    try:
        origin.request(method, path, json.dumps(body) if body is not None else None,
                       {"Host": "api." + domain, "X-API-KEY": key, "Content-Type": "application/json", **(headers or {})})
        response = origin.getresponse()
        wire = response.read()
        if allow_missing and response.status == 404:
            return None
        if response.status != status:
            err = json.loads(wire or b"{}").get("message", "unexpected response")
            raise RuntimeError(f"{method} {path}: expected {status}, received {response.status}: {err}")
        return json.loads(wire) if wire else None
    finally:
        origin.close()


def record(kind, start, **fields):
    sample = dict(phase=kind, ms=round((time.monotonic() - start) * 1000, 2), **fields)
    with metrics_file.open("a") as log:
        print(json.dumps(sample), file=log)
    print(sample, flush=True)


def declared(n, first=None):
    return [] if n == 0 else [
        dict(name="project", mounts=mounts, **(first or {"slot": {}})),
        *(dict(name=f"w{i}", mounts=[{"path": f"/workspace-{i}"}], slot={}) for i in range(1, n))]


def create(template, entries, phase, count):
    body = {"templateID": template, "timeout": 600}
    headers = {"X-Kuasar-Sandbox-Resource": '{"capacity":{"cpu":1,"memory":"512MiB"}}'}
    # Keep the bare fixture's application mount namespace alive for native exec.
    if template == image:
        headers["X-Kuasar-Sandbox-Launch"] = json.dumps({"exec": "/bin/sleep", "args": ["3600"]})
    if entries is not None:
        headers["X-Kuasar-Sandbox-Workspace"] = json.dumps(entries)
    start = time.monotonic()
    sid = request("POST", "/sandboxes", body, status=201, headers=headers)["sandboxID"]
    live.add(sid)
    detail = wait_running(sid, phase, start)
    record("running", start, source=phase, count=count)
    topo = json.loads((detail.get("metadata") or {}).get("kuasar-sandbox.workspace", "[]"))
    assert len(topo) == count and all(set(x) == {"name", "mounts"} for x in topo), topo
    return sid


def wait_running(sid, phase, start):
    while True:
        detail = request("GET", f"/sandboxes/{sid}")
        if detail["state"] == "running":
            return detail
        if detail["state"] == "dead" or time.monotonic() - start > 120:
            raise RuntimeError(f"{phase}: launch {sid}: {detail.get('terminalReason', detail['state'])}")
        time.sleep(.01)


def control(sid, name, op, body=None, **kw):
    return request("POST", f"/sandboxes/{sid}/workspaces/{op}?" + urlencode({"name": name}), body, **kw)


def states(sid):
    listing = request("GET", f"/sandboxes/{sid}/workspaces")
    return {x["name"]: x for x in listing["workspaces"]}


def guest(sid, cmd, label=None, *, capture=False):
    token = request("POST", f"/sandboxes/{sid}/exec-sessions", {}, status=201)["execAccessToken"]
    start = time.monotonic()
    result = subprocess.run(
        [bin_dir / "sandbox-ctl", "exec", "--proxy", "http://127.0.0.1:" + proxy,
         "--proxy-header", "E2b-Sandbox-Id: " + sid, "--proxy-header", "E2b-Sandbox-Service: exec",
         "--proxy-header", "X-Access-Token: " + token, "--", "/bin/sh", "-ec", cmd],
        check=True, timeout=60, stdout=subprocess.PIPE if capture else None)
    if label:
        record("first_guest_read", start, source=label)
    return result.stdout


def pause(sid, memory):
    request("POST", f"/sandboxes/{sid}/pause", {"memory": memory}, status=204)
    assert request("GET", f"/sandboxes/{sid}")["state"] == "paused"


def template_of(sid):
    return request("POST", f"/sandboxes/{sid}/export", {"keepSource": True, "toTemplate": True})["result"]


def delete(sid):
    request("DELETE", f"/sandboxes/{sid}", status=204)
    live.discard(sid)


def attach(sid, token, label):
    disks = states(sid)
    assert disks["project"]["state"] == "unattached"
    start = time.monotonic()
    subprocess.run([bin_dir / "node-ctl", "workspace", "attach", sid, "--name", "project",
                    "--token-file", "-"], input=token.encode(), check=True, timeout=90)
    record("attach", start, source=label)
    assert states(sid)["project"]["state"] == "attached"
    control(sid, "project", "attach", {"disk": {"migrationToken": token}}, status=204)
    control(sid, "project", "attach", {"disk": {}}, status=409)


def immediate_export(memory, workspace_only):
    kind = "workspace" if workspace_only else "sandbox"
    label = f"immediate-{kind}-{'memory' if memory else 'disk'}"
    disk = {"kind": "disk", "version": 1, "size": 256 << 20}
    source = create(image, declared(1, {"disk": disk}), label, 1)
    check = ('test "$(wc -c < /data/blob)" -eq 67108864; '
             'sha256sum /data/blob; cat /proc/sys/kernel/random/boot_id')
    digest, _, boot = guest(source, "dd if=/dev/urandom of=/data/blob bs=1M count=64 && sync; " + check,
                            capture=True).split()

    # Each route gets its own first request. Even pause()'s GET can hide the
    # window before the previous runtime retires or disk replay finishes.
    start = time.monotonic()
    request("POST", f"/sandboxes/{source}/pause", {"memory": memory}, status=204)
    if workspace_only:
        report = control(source, "project", "export", {})
    else:
        report = request("POST", f"/sandboxes/{source}/export", {"keepSource": True, "toTemplate": False})
    record("pause_and_export", start, source=label)
    token = report["result"]
    assert token.startswith("kwt1." if workspace_only else "kmt1.")
    assert request("GET", f"/sandboxes/{source}")["state"] == "paused"

    # DELETE acknowledges admission. Wait for finalization before reusing
    # the sandbox ID or reading from the independently published disk.
    delete(source)
    deadline = time.monotonic() + 120
    while request("GET", f"/sandboxes/{source}", allow_missing=True) is not None:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{label}: source deletion did not complete")
        time.sleep(.1)

    if workspace_only:
        restored = create(image, declared(1, {"disk": {"migrationToken": token}}), label + "-import", 1)
    else:
        restored = request("POST", "/sandboxes/import", {"token": token})["sandboxID"]
        live.add(restored)
        assert restored == source
        start = time.monotonic()
        request("POST", f"/sandboxes/{restored}/connect", {"timeout": 600})
        wait_running(restored, label, start)

    # A memory restore can still have the original file in the guest page cache.
    actual, _, current_boot = guest(restored, "sync; echo 3 > /proc/sys/vm/drop_caches; " + check,
                                    capture=True).split()
    assert actual == digest, f"{label}: workspace payload changed"
    assert (current_boot == boot) == (memory and not workspace_only), f"{label}: wrong boot identity"
    delete(restored)


def sbx_append():
    source = create(image, declared(1, {"disk": {}}), "sbx-source", 1)
    guest(source, "echo parent > /data/value; sync")
    pause(source, False)
    template = template_of(source)
    delete(source)

    extra = [{"name": "extra", "mounts": [{"path": "/extra"}], "disk": {}},
             {"name": "later", "mounts": [{"path": "/later"}], "slot": {}}]
    child = create(template, extra, "sbx-append", 3)
    assert states(child)["later"]["state"] == "unattached"
    control(child, "later", "attach", {"disk": {}}, status=204)
    guest(child, 'test "$(cat /data/value)" = parent; echo child > /data/value; '
                 'echo extra > /extra/value; echo later > /later/value; sync')
    pause(child, True)
    assert states(child)["extra"]["state"] == "attached"
    request("POST", f"/sandboxes/{child}/connect", {})
    guest(child, 'test "$(cat /data/value)" = child; test "$(cat /extra/value)" = extra; '
                 'test "$(cat /later/value)" = later')
    delete(child)
    sibling = create(template, None, "sbx-parent-reused", 1)
    guest(sibling, 'test "$(cat /data/value)" = parent; test ! -e /extra/value; test ! -e /later/value')
    delete(sibling)


def build_steps(source_template=image, pending_default=False, memory=False):
    cpu = int(os.environ["BUILDER_CPU"])
    if source_template == image:
        seed = create(image, declared(1, {"disk": {}}), "build-inherited-seed", 1)
        guest(seed, "echo inherited > /data/original; sync")
        pause(seed, False)
        source_template = template_of(seed)
        delete(seed)
    target = {"kind": "sandbox", "memory": memory}
    headers = {
        "X-Kuasar-Sandbox-Resource": '{"capacity":{"cpu":1,"memory":"512MiB"}}',
        "X-Kuasar-Sandbox-Builder": json.dumps({
            "target": target, "resources": {"cpu": cpu, "memory": "6GiB", "storage": "4GiB"}}),
    }
    # New media is rejected at registration, before a worker can take ownership.
    request("POST", "/v3/templates", {"name": "workspace-new-media-rejected", "profile": "bare",
            "cpuCount": cpu, "memoryMB": 6144},
            headers={**headers, "X-Kuasar-Sandbox-Workspace": json.dumps(declared(1, {"disk": {}}))},
            status=400)
    headers["X-Kuasar-Sandbox-Workspace"] = json.dumps([
        {"name": "added", "mounts": [{"path": "/added-workspace"}], "slot": {}}])
    if memory:
        # /c-once is in the rootfs. A later cold launch must NOT recreate a
        # missing Workspace marker, so E independently proves C disk capture.
        headers["X-Kuasar-Sandbox-Launch"] = json.dumps({
            "exec": "/bin/sh", "args": ["-ec",
                "if test ! -e /c-once; then echo phase-c > /data/c-only; touch /c-once; sync; fi; exec sleep 3600"]})
    build = request("POST", "/v3/templates", {"name": "workspace-steps-memory" if memory else "workspace-steps",
                    "profile": "bare", "cpuCount": cpu, "memoryMB": 6144}, headers=headers, status=202)
    tid, bid = build["templateID"], build["buildID"]
    if pending_default:
        steps = [{"type": "RUN", "args": ["echo root > /workspace-step"]}]
    else:
        steps = [{"type": "RUN", "args": ["test $(cat /data/original) = inherited; echo first > /data/build-only; echo root > /workspace-step"]},
                 {"type": "RUN", "args": ['test "$(cat /data/build-only)" = first; echo second >> /workspace-step']}]
    steps.append({"type": "RUN", "args": [
        "mkdir -p /added-workspace && echo phase-b > /added-workspace/build-only"]})
    request("POST", f"/v2/templates/{tid}/builds/{bid}", {"fromTemplate": source_template, "steps": steps}, status=202)
    deadline = time.monotonic() + 480
    while time.monotonic() < deadline:
        result = request("GET", f"/templates/{tid}/builds/{bid}/status")
        if result["status"] == "ready":
            break
        if result["status"] == "error":
            raise AssertionError(f"workspace build {bid} failed: {result.get('logs', [])}")
        time.sleep(1)
    else:
        raise TimeoutError(f"workspace build {bid} did not complete")
    assert result["kind"] == ("snp" if memory else "sbx"), result
    templates = [result["templateID"]]
    if memory:
        encoded = templates[0].split("-", 2)[2]
        ref = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode()
        info = json.loads(subprocess.check_output([bin_dir / "sandbox-ctl", "info", "--json",
                          "--manifest-config", os.environ["WORKSPACE_MANIFEST_CONFIG"], ref]))
        runtime = info.get("SandboxRef") or info.get("sandbox_ref")
        assert runtime, info
        templates.append("bare-sbx-" + base64.urlsafe_b64encode(runtime.encode()).decode().rstrip("="))
    for template in templates:
        child = create(template, None, "workspace-build-" + ("S" if "-snp-" in template else "E"), 2)
        guest(child, 'test "$(head -1 /workspace-step)" = root; test ! -e /data/build-only')
        assert states(child)["added"]["state"] == "unattached"
        # A non-recursive bind of / exposes the flattened root below the slot's
        # mount. Checking the visible slot alone would mask a leaked B marker.
        guest(child, 'view=$(mktemp -d); mount -o bind / "$view"; '
                     "trap 'umount \"$view\"; rmdir \"$view\"' EXIT; "
                     'test "$(head -1 "$view/workspace-step")" = root; '
                     'test ! -e "$view/added-workspace/build-only"')
        if pending_default:
            assert states(child)["project"]["state"] == "unattached"
        else:
            guest(child, 'test "$(cat /data/original)" = inherited; test "$(tail -1 /workspace-step)" = second')
            if memory:
                guest(child, 'test -e /c-once; test "$(cat /data/c-only)" = phase-c')
        delete(child)


def explicit_size_precedence():
    size = 16 << 20
    disk = {"kind": "disk", "version": 1, "size": size}
    sid = create(image, declared(1, {"disk": disk}), "explicit-size", 1)
    assert states(sid)["project"]["sizeBytes"] == size
    guest(sid, "echo sized > /data/value; sync")
    pause(sid, False)
    saved = template_of(sid)
    delete(sid)
    restored = create(saved, None, "explicit-size-restored", 1)
    assert states(restored)["project"]["sizeBytes"] == size
    guest(restored, 'test "$(cat /data/value)" = sized')
    delete(restored)


def fixed_slot_defaults():
    size = 16 << 20
    fixed = {"slot": {"size": "16MiB"}}
    source = create(image, declared(1, fixed), "fixed-slot", 1)
    assert states(source)["project"]["state"] == "unattached"
    assert states(source)["project"]["sizeBytes"] == size
    pause(source, False)
    empty_template = template_of(source)
    delete(source)

    # Pending Create and Build choose capacity from the exact captured E.
    selected = create(empty_template, [{"name": "project", "disk": {}}], "fixed-slot-create", 1)
    assert states(selected)["project"]["sizeBytes"] == size
    guest(selected, "echo selected > /data/value; sync")
    delete(selected)
    build_steps(empty_template, pending_default=True)

    live_slot = create(empty_template, None, "fixed-slot-attach", 1)
    control(live_slot, "project", "attach", {"disk": {}}, status=204)
    assert states(live_slot)["project"]["sizeBytes"] == size
    guest(live_slot, "echo retained > /data/value; sync")
    control(live_slot, "project", "attach", {"disk": {}}, status=204)
    guest(live_slot, 'test "$(cat /data/value)" = retained')
    pause(live_slot, False)
    captured = template_of(live_slot)
    delete(live_slot)
    restored = create(captured, None, "fixed-slot-restored", 1)
    guest(restored, 'test "$(cat /data/value)" = retained')
    delete(restored)

    dynamic = create(image, declared(1), "dynamic-without-default", 1)
    control(dynamic, "project", "attach", {"disk": {}}, status=400)
    assert states(dynamic)["project"]["state"] == "unattached"
    control(dynamic, "project", "attach", {"disk": {"kind": "disk", "version": 1, "size": size}}, status=204)
    assert states(dynamic)["project"]["sizeBytes"] == size
    guest(dynamic, "echo explicit > /data/value; sync")
    delete(dynamic)


def assert_published_parents(template, parent, source_ids):
    # Inspect the public SBX artifact, without decoding the opaque workspace token.
    profile, kind, encoded = template.split("-", 2)
    assert profile == "bare" and kind == "sbx"
    ref = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode()
    args = [bin_dir / "sandbox-ctl", "info", "--json", "--manifest-config", os.environ["WORKSPACE_MANIFEST_CONFIG"]]
    for sid in source_ids:
        digest = hashlib.sha256(sid.encode()).hexdigest()
        location = Path(parent, digest[:2], digest[2:4], sid)
        args.extend(["--ref-location", sid + "=" + location.as_uri()])
    info = json.loads(subprocess.check_output([*args, ref], timeout=90))
    disk = next(d for d in info["Boot"]["Disks"] if d["Name"] == "project")
    refs = [disk["Base"], *(disk.get("BaseFromRefs") or [])]
    expected_mode = os.environ.get("WORKSPACE_EXPECT_MODE")
    if expected_mode:
        import zipfile
        for raw in refs:
            match = re.search(r"@location:([^@]+)", raw)
            assert match, raw
            sid = match.group(1)
            digest = hashlib.sha256(sid.encode()).hexdigest()
            name = raw.removeprefix("file://").split("@", 1)[0]
            path = Path(parent, digest[:2], digest[2:4], sid, name)
            assert path.is_file() and zipfile.is_zipfile(path) == (expected_mode == "bundle"), (expected_mode, raw)
    locations = {match.group(1) for raw in refs if (match := re.search(r"@location:([^@]+)", raw))}
    assert set(source_ids[:-1]) <= locations, "workspace export copied or lost an already published parent"
    Path(out_dir, "workspace-publication.json").write_text(json.dumps({
        "destination": "named", "preserved_parent_locations": len(source_ids) - 1,
        "second_handoff": "passed",
    }) + "\n")


def handoff(named_parent=None):
    metrics_file.parent.mkdir(parents=True, exist_ok=True)
    metrics_file.write_text("")
    source = create(image, declared(1, {"disk": {}}), "img-new-disk", 1)
    guest(source, "echo source > /data/value; echo result > /output/value; sync")
    control(source, "project", "export", {}, status=409)
    pause(source, True)
    assert states(source)["project"]["state"] == "attached"
    control(source, "project", "attach", {"disk": {}}, status=409)
    token = subprocess.check_output([bin_dir / "node-ctl", "workspace", "export", source, "--name", "project"], text=True).strip()
    assert token.startswith("kwt1.")
    captured = template_of(source)
    child = create(captured, None, "snp-attached", 1)
    guest(child, "test \"$(cat /data/value)\" = source; test \"$(cat /output/value)\" = result")
    delete(child)
    request("POST", f"/sandboxes/{source}/connect", {})
    guest(source, "echo resumed-source > /data/value; sync")
    delete(source)
    imported = create(image, declared(1, {"disk": {"migrationToken": token}}), "img-import", 1)
    guest(imported, "test \"$(cat /data/value)\" = source; test \"$(cat /output/value)\" = result; echo private-b > /data/value; sync")
    for cycle, memory in enumerate((False, True, False, True), 1):
        guest(imported, f"echo cycle-{cycle} >> /data/cycles; sync")
        pause(imported, memory)
        request("POST", f"/sandboxes/{imported}/connect", {})
        guest(imported, f'test "$(wc -l < /data/cycles)" = {cycle}; '
                        'test "$(cat /data/value)" = private-b; test "$(cat /output/value)" = result')
    record("handoff_repeated_resume", time.monotonic(), cycles=4, source_deleted=True,
           shared_filesystem=("nfs" if os.environ.get("WORKSPACE_SHARED_PARENT") else "local") if named_parent else "store")
    for n in ([1] if named_parent else [0, 1, 8]):
        seed = create(image, declared(n) if n else None, "img", n)
        if n:
            assert all(x["state"] == "unattached" for x in states(seed).values())
        pause(seed, True)
        if n:
            control(seed, "project", "export", {}, status=409)
        template = template_of(seed)
        delete(seed)
        restored = create(template, None, "snp", n)
        assert len(states(restored)) == n
        if n:
            attach(restored, token, "snp-" + str(n))
            guest(restored, "test \"$(cat /data/value)\" = source; test \"$(cat /output/value)\" = result; echo private-c > /data/value", f"snp-{n}")
            guest(imported, "test \"$(cat /data/value)\" = private-b")
        delete(restored)
        if n == 1:
            captured_choice = create(template, [{"name": "project", "disk": {"migrationToken": token}}], "snp-create-attach", 1)
            guest(captured_choice, "test \"$(cat /data/value)\" = source")
            delete(captured_choice)
    if named_parent:
        pause(imported, False)
        exported = control(imported, "project", "export", {})
        assert set(exported) == {"result", "refs", "diskRefs", "removedRefs"}, exported
        assert exported["refs"] is True, exported
        assert exported["diskRefs"] and exported["diskRefs"] == sorted(set(exported["diskRefs"])), exported
        assert exported["removedRefs"] == sorted(set(exported["removedRefs"])), exported
        assert not set(exported["diskRefs"]) & set(exported["removedRefs"]), exported
        next_token = exported["result"]
        assert next_token.startswith("kwt1."), exported
        receiver = create(image, declared(1), "named-second-handoff", 1)
        attach(receiver, next_token, "named-second-handoff")
        guest(receiver, 'test "$(cat /data/value)" = private-b; test "$(cat /output/value)" = result; sync')
        pause(receiver, False)
        assert_published_parents(template_of(receiver), named_parent, [source, imported, receiver])
        delete(receiver)
    delete(imported)


def live_handoff():
    def objects(sid):
        root = Path(os.environ["LIVE_SANDBOX_ROOT"], sid)
        for path in root.glob("**/.holder/*.json"):
            record = json.loads(path.read_text())
            if record.get("origin", {}).get("kind") == "live":
                yield record

    disk_spec = {"kind": "disk", "version": 1, "size": 128 << 20}
    entries = declared(2, {"disk": disk_spec})
    del entries[1]["slot"]
    entries[1]["disk"] = disk_spec
    source = create(image, entries, "live-source", 2)
    guest(source, "echo frozen > /data/value; echo separate > /workspace-1/test; sync")
    boot_id = guest(source, "cat /proc/sys/kernel/random/boot_id", capture=True)
    saved = request("POST", f"/sandboxes/{source}/pause", {"checkpoint": True})["checkpointID"]
    path = f"/sandboxes/{source}/checkpoints/{saved}"
    try:
        def export(phase, *args):
            start = time.monotonic()
            raw = subprocess.check_output([bin_dir / "node-ctl", *args, "--live", "--checkpoint", saved,
                                           "--ttl", "10m", "--json"], timeout=120)
            result = json.loads(raw)
            record("live_export", start, source=phase)
            assert result["live"] and result["refs"] and result["liveRefs"]
            return result["result"]

        def check(sid, *, start=None, label="live"):
            guest(sid, 'test "$(cat /data/value)" = frozen', label)
            deadline = time.monotonic() + 120
            while not request("GET", f"/sandboxes/{sid}")["liveLocalized"]:
                if time.monotonic() > deadline:
                    raise TimeoutError("Live workspace did not localize")
                time.sleep(.2)

            if start is not None:
                record("live_localized_observed", start, source=label)

        # A first ordinary export needs E and exactly one of two modified
        # disks. It must fit one slot, even before the session is reaped.
        single = export("single-slot", "export-sandbox", source, "--max-sessions", "1")
        one = request("POST", "/sandboxes/import",
                      {"token": single, "sandboxID": "single-" + os.urandom(10).hex()})["sandboxID"]
        live.add(one)
        assert control(one, "project", "export", {})["result"].startswith("kwt1.")
        staged = {obj["id"]: obj["metadata"]["role"] for obj in objects(one)}
        assert sorted(staged.values()) == ["E", "overlay"]

        def wait_publisher():
            deadline = time.monotonic() + 60
            while True:
                listing = request("GET", f"/sandboxes/{source}/checkpoints")["checkpoints"]
                item = next(row for row in listing if row["checkpointID"] == saved)
                assert item["liveMaxSessions"] == 1
                if item["liveSessions"] == item["liveStarting"] == 0:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("single-slot export did not release its publisher")
                time.sleep(.2)

        wait_publisher()
        request("POST", f"/sandboxes/{one}/connect", {"timeout": 600})
        wait_running(one, "staged-memory", time.monotonic())
        assert guest(one, "cat /proc/sys/kernel/random/boot_id", capture=True) == boot_id
        check(one)
        # Both the workspace staged before launch and the remaining memory
        # inputs use the local receiver even on a Bundle delivery node.
        received = [obj for obj in objects(one) if not obj.get("deleted")]
        assert set(staged) <= {obj["id"] for obj in received}
        assert all(obj["complete"] and obj["local_ref"].startswith("file://")
                   and "@manifest:" not in obj["local_ref"] for obj in received), received
        pause(one, False)
        deadline = time.monotonic() + 60
        while True:
            active = {obj["id"]: obj["metadata"]["role"] for obj in objects(one) if not obj.get("deleted")}
            if staged.keys().isdisjoint(active) and list(active.values()).count("overlay") == 2:
                break
            if time.monotonic() > deadline:
                raise TimeoutError("Workspace staging objects retained after successor")
            time.sleep(.2)
        wait_publisher()
        request("DELETE", path + "/live", status=204)
        request("POST", f"/sandboxes/{one}/connect", {"timeout": 600})
        wait_running(one, "staged-offline", time.monotonic())
        check(one)
        guest(one, 'test "$(cat /workspace-1/test)" = separate')
        delete(one)

        disk = export("initial-disk", "workspace", "export", source, "--name", "project")
        export("repeat-disk", "workspace", "export", source, "--name", "project")
        token = export("whole", "export-sandbox", source)
        template = export("template", "export-sandbox", source, "--to-template")
        listed = request("GET", f"/sandboxes/{source}/checkpoints")["checkpoints"]
        assert any(row["checkpointID"] == saved and row["liveState"] == "published" and
                   row["liveSessions"] == 0 and row["liveStarting"] == 0 for row in listed)
        request("DELETE", path, status=409)
        # All three consumers must keep seeing the retained version.
        request("POST", f"/sandboxes/{source}/connect", {"timeout": 600})
        wait_running(source, "resume-source", time.monotonic())
        guest(source, "echo newer > /data/value; sync")
        # Fail network attachment after preparing E. Only the private
        # switch socket of this test is unavailable, for one cold attempt.
        retry = request("POST", "/sandboxes/import",
                        {"token": token, "sandboxID": "retry-" + os.urandom(10).hex()})["sandboxID"]
        live.add(retry)
        tap = Path(os.environ["LIVE_TAPFD_SOCKET"])
        held = tap.rename(tap.with_suffix(".held"))
        try:
            request("POST", f"/sandboxes/{retry}/connect", {"timeout": 600, "memory": False})
            deadline = time.monotonic() + 60
            while True:
                state = request("GET", f"/sandboxes/{retry}")["state"]
                if state == "paused" and list(objects(retry)):
                    break
                if state == "dead" or time.monotonic() > deadline:
                    raise RuntimeError(f"cold rollback failed with state {state}")
                time.sleep(.1)
            assert sorted(obj["metadata"]["role"] for obj in objects(retry)) == ["E", "overlay", "overlay"]
        finally:
            held.rename(tap)
        request("POST", f"/sandboxes/{retry}/connect", {"timeout": 600})
        wait_running(retry, "memory-after-cold-rollback", time.monotonic())
        assert guest(retry, "cat /proc/sys/kernel/random/boot_id", capture=True) == boot_id
        check(retry)
        delete(retry)

        for label, imported, connected in (
                ("live-disk", {"memory": False}, {}),
                ("live-connect-cold", {}, {"memory": False}),
                ("live-memory", {}, {})):
            target = "live-" + os.urandom(10).hex()
            sid = request("POST", "/sandboxes/import",
                          {"token": token, "sandboxID": target, **imported})["sandboxID"]
            live.add(sid)
            assert sid == target and not request("GET", f"/sandboxes/{sid}")["liveLocalized"]
            assert states(sid)["project"]["state"] == "attached"
            start = time.monotonic()
            request("POST", f"/sandboxes/{sid}/connect", {"timeout": 600, **connected})
            wait_running(sid, label, start)
            record("running", start, source=label)
            check(sid, start=start, label=label)
            roles = {obj["metadata"]["role"] for obj in objects(sid)}
            assert "E" in roles and ("S" in roles) == (label == "live-memory"), roles
            if label != "live-memory":
                delete(sid)
                continue
            successor = sid
            pause(successor, False)
            deadline = time.monotonic() + 60
            while not any(obj.get("deleted") for obj in objects(successor)):
                if time.monotonic() > deadline:
                    raise TimeoutError("superseded memory root still retained")
                time.sleep(.2)
            assert request("GET", f"/sandboxes/{successor}")["liveLocalized"]
        # Re-export an imported S/E pair before first launch. Ordinary V2
        # publication must materialize the selected Live dependencies.
        relay = request("POST", "/sandboxes/import",
                        {"token": token, "sandboxID": "relay-" + os.urandom(10).hex()})["sandboxID"]
        live.add(relay)
        normal_disk = control(relay, "project", "export", {})
        assert normal_disk["result"].startswith("kwt1.") and "live://" not in json.dumps(normal_disk)
        # Authenticate E and copy project only. The source also has memory
        # and an independently modified second disk.
        assert sorted(obj["metadata"]["role"] for obj in objects(relay)) == ["E", "overlay"]
        ordinary = request("POST", f"/sandboxes/{relay}/export", {"keepSource": True})
        assert not request("GET", f"/sandboxes/{relay}")["liveLocalized"]
        assert not ordinary.get("live") and "live://" not in json.dumps(ordinary)
        delete(relay)

        for memory in (False, True):
            child = create(template, None, "live-template", 2)
            check(child)
            guest(child, "echo private > /data/value; sync")
            # The migrated sandbox's template belongs to this publication,
            # even if its own parent was created from a Live template.
            cid = request("POST", f"/sandboxes/{child}/pause",
                          {"checkpoint": True, "memory": memory})["checkpointID"]
            view = {"checkpointID": cid, "live": True, "keepSource": True}
            endpoint = f"/sandboxes/{child}/export"
            issued = request("POST", endpoint, {**view, "ttl": "10m"})["result"]
            try:
                if not memory:
                    request("POST", f"/sandboxes/{child}/reset", status=204)
                tid = request("POST", endpoint, {**view, "toTemplate": True})["result"]
                hop = request("POST", "/sandboxes/import",
                               {"token": issued, "sandboxID": "hop-" + os.urandom(10).hex()})["sandboxID"]
                live.add(hop)
                assert tid != template and request("GET", f"/sandboxes/{hop}")["templateID"] == tid
                renewed = request("POST", endpoint, {**view, "ttl": "15m"})["result"]
                extended = request("POST", endpoint, {**view, "toTemplate": True})["result"]
                assert extended != tid
                for token in (renewed, issued):
                    again = request("POST", "/sandboxes/import", {"token": token, "sandboxID": hop})
                    assert again["sandboxID"] == hop
                    assert request("GET", f"/sandboxes/{hop}")["templateID"] == extended
                delete(hop)
            finally:
                request("DELETE", f"/sandboxes/{child}/checkpoints/{cid}/live", status=204)
            delete(child)
        seed = create(image, declared(1), "live-slot-source", 1)
        pause(seed, True)
        retained = template_of(seed)
        delete(seed)
        child = create(retained, [{"name": "project", "disk": {"migrationToken": disk}}],
                       "live-saved-slot", 1)
        check(child)
        delete(child)
        child = create(image, declared(1, {"disk": {"migrationToken": disk}}), "live-image", 1)
        check(child)
        delete(child)
        child = create(image, declared(1), "live-hot-bind", 1)
        attach(child, disk, "live-attach")
        check(child)
        pause(child, False)
    finally:
        request("DELETE", path + "/live", status=204)
    request("DELETE", path, status=204)
    request("POST", f"/sandboxes/{successor}/connect", {"timeout": 600})
    wait_running(successor, "successor-offline", time.monotonic())
    check(successor)
    guest(successor, 'test "$(cat /workspace-1/test)" = separate')
    delete(successor)
    request("POST", f"/sandboxes/{child}/connect", {"timeout": 600})
    wait_running(child, "live-offline", time.monotonic())
    check(child)
    delete(child)
    restored = request("POST", "/sandboxes/import",
                       {"token": ordinary["result"], "sandboxID": "ordinary-" + os.urandom(10).hex()})["sandboxID"]
    live.add(restored)
    assert "liveLocalized" not in request("GET", f"/sandboxes/{restored}")
    assert states(restored)["project"]["state"] == "attached"
    request("POST", f"/sandboxes/{restored}/connect", {"timeout": 600})
    wait_running(restored, "ordinary-offline", time.monotonic())
    guest(restored, 'test "$(cat /data/value)" = frozen')
    delete(restored)
    added = create(image, declared(1, {"disk": {"migrationToken": normal_disk["result"]}}),
                   "ordinary-disk-offline", 1)
    guest(added, 'test "$(cat /data/value)" = frozen')
    delete(added)
    # Import checks credentials locally. A closed source is discovered only
    # after first Connect. The failed run cannot become a localized receiver.
    failed = request("POST", "/sandboxes/import",
                     {"token": token, "sandboxID": "gone-" + os.urandom(10).hex()})["sandboxID"]
    live.add(failed)
    request("POST", f"/sandboxes/{failed}/connect", {"timeout": 600})
    deadline = time.monotonic() + 30
    while True:
        detail = request("GET", f"/sandboxes/{failed}")
        assert not detail["liveLocalized"]
        if detail["state"] == "dead":
            break
        if time.monotonic() > deadline:
            raise TimeoutError("first launch after withdrawal did not terminate")
        time.sleep(.2)
    delete(failed)
    delete(source)


try:
    if os.environ.get("WORKSPACE_DEFAULT_TEST") == "fixed-slot":
        fixed_slot_defaults()
    elif os.environ.get("WORKSPACE_DEFAULT_TEST") == "named-handoff":
        handoff(named_parent=os.environ["WORKSPACE_NAMED_PARENT"])
        if os.environ.get("WORKSPACE_EXPECT_MODE") == "local":
            for memory in (False, True):
                immediate_export(memory, workspace_only=False)
                immediate_export(memory, workspace_only=True)
    else:
        handoff()
        if os.environ.get("WORKSPACE_TEST_LIVE") == "1":
            live_handoff()
        sbx_append()
        build_steps()
        build_steps(memory=True)
        explicit_size_precedence()
finally:
    for remaining in list(live):
        try:
            delete(remaining)
        except Exception as e:
            print("cleanup:", e, file=sys.stderr)
