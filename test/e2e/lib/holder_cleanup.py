"""Stop only detached Holder processes owned by a completed execute fixture.

Normal teardown and interrupted-run recovery call this after stopping the
fixture's Runtime units, before deleting its private leases and content.
"""
import json
import os
from pathlib import Path
import re
import select
import signal
import sys


def owned_process(work, path, row, proc=Path("/proc")):
    cid = row.get("client_id", "")
    if (not re.fullmatch(r"[0-9a-f]{32}", cid) or path.name != "client-" + cid + ".json"
            or row.get("version") != 2 or row.get("controller_socket") != str(work / "sandbox-resource.sock")):
        raise ValueError("invalid execute Holder lease ownership")
    identity = row["process"]
    if identity["boot_id"] != (proc / "sys/kernel/random/boot_id").read_text().strip():
        return None
    pid = identity["pid"]
    if type(pid) is not int or pid <= 0:
        raise ValueError("invalid execute Holder process")
    process = proc / str(pid)
    try:
        stat = (process / "stat").read_text().rsplit(")", 1)[1].split()
        if stat[0] in ("Z", "X") or int(stat[19]) != identity["start_time"]:
            return None
        args = (process / "cmdline").read_bytes().split(b"\0")
        cgroup = (process / "cgroup").read_text().strip()
    except FileNotFoundError:
        return None
    def argument(name):
        indices = [index for index, value in enumerate(args) if value == name.encode()]
        if len(indices) != 1 or indices[0] + 1 >= len(args):
            raise ValueError("ambiguous execute Holder arguments")
        return args[indices[0] + 1].decode()
    root = work / "lib/sandboxes"
    directory = Path(argument("--checkpoint-dir"))
    if (len(args) < 2 or Path(args[0].decode()).name != "sandbox-ctl" or args[1] != b"holder"
            or directory != root / row["sandbox_id"] / "checkpoint"
            or directory != directory.resolve() or not directory.is_relative_to(root)
            or argument("--resource-id") != cid
            or argument("--resource-ctl") != str(work / "sandbox-resource.sock")
            or cgroup != "0::/sandbox.slice/sandbox-holder.slice/kuasar-holder-" + cid + ".scope"):
        raise ValueError("live execute Holder identity disagrees with its lease")
    return pid


def cleanup(work):
    work = Path(work)
    if not work.is_absolute() or work != work.resolve():
        raise ValueError("execute work directory must be canonical")
    directory = work / "sandbox-resource.sock.leases"
    if directory.is_symlink():
        raise ValueError("execute lease directory must not be a symlink")
    for path in sorted(directory.glob("client-*.json")):
        try:
            if path.is_symlink() or path.stat().st_uid != os.geteuid():
                raise ValueError("unsafe execute lease file")
            row = json.loads(path.read_text())
        except FileNotFoundError:
            continue  # The holder completed its ordinary Release.
        if row.get("role") != "holder":
            continue
        pid = owned_process(work, path, row)
        if pid is None:
            continue
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            continue
        try:
            # Revalidate after opening the pidfd so PID reuse cannot select a
            # different process between observing the lease and signalling.
            if owned_process(work, path, row) != pid:
                continue
            try:
                signal.pidfd_send_signal(fd, signal.SIGKILL)
            except ProcessLookupError:
                continue
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            if not poll.poll(5000):
                raise RuntimeError("execute Holder did not exit")
        finally:
            os.close(fd)


if __name__ == "__main__":
    cleanup(sys.argv[1])
