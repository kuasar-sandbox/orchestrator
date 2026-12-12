#!/usr/bin/env bash
# e2e-requires: ["bpf-map","bpf-tc","cgroup-v2","docker","journald","kvm","netns","systemd","tun","userfaultfd"]
# Actual HTTP, SQLite, VMM and resource ledger; private ENOSPC delays all holders.
set -euo pipefail
umask 077
if [ -z "${CHECKPOINT_HOLDER_FORMAT:-}" ]; then
    for format in local bundle; do
        CHECKPOINT_HOLDER_FORMAT=$format OUT="${OUT:?}/$format" bash "$0"
    done
    exit 0
fi
case "$CHECKPOINT_HOLDER_FORMAT" in local|bundle) ;; *) exit 2 ;; esac
. "${E2E_LIB:?}/orchestrator/execute_env.sh"
. "$SCRIPT_DIR/execute_checkpoint.sh"
. "$SCRIPT_DIR/execute_template.sh"
export PYTHONPATH="$E2E_LIB/sandboxer${PYTHONPATH:+:$PYTHONPATH}"
mkdir -p "$CASE_OUT"
write_orchestrator_config unset controller "$CHECKPOINT_HOLDER_FORMAT"
sed -i '/^resource_listen:$/a\  watermarks: { startup_factor: 0.8 }' "$WORK/config.yaml"
start_orchestrator "$WORK/orch.log"
wait_mmds_listener
"$BIN/node-ctl" manifest-key add --socket "$WORK/node-ctl.socket" "$MK" >/dev/null
build_image_template e2b

mkdir -p "$CHECKPOINT_ROOT"
python3 - "$WORK" "$CHECKPOINT_ROOT" <<'PY'
from pathlib import Path
import sys
work,root=map(Path,sys.argv[1:])
assert work.resolve()==work and root.resolve()==root and root==work/'lib/sandboxes'
assert not list(root.iterdir()),'refusing to hide another sandbox'
PY
MOUNT_ID=""
MOUNT_CREATED=0
FILLER="$CHECKPOINT_ROOT/.holder-test-filler"
holder_cleanup() {
    local status=$? current=""
    trap - EXIT
    set +e
    if [ "$MOUNT_CREATED" = 1 ]; then
        current=$(findmnt -rn -M "$CHECKPOINT_ROOT" -o ID)
        if [ -n "$MOUNT_ID" ] && [ "$current" = "$MOUNT_ID" ]; then
            rm -f -- "$FILLER"
            stop_orchestrator
            stop_owned_units "$RUNNER_PREFIX" "$BUILDER_PREFIX"
            # Detached group holders survive ordinary unit teardown. On failure,
            # retire only this private fixture's exact PID/start-time/boot peers;
            # pidfds prevent signaling a reused PID during cleanup.
            if ! python3 - "$CHECKPOINT_ROOT" "${SID:-}" <<'PY_HOLDER_CLEANUP'
import os, pathlib, signal, sys, time
from holder_records import alive, captures
root,sid=pathlib.Path(sys.argv[1]),sys.argv[2]
peers=[]
if sid:
    for r in captures(root/sid/'checkpoint'):
        peer=r['holder']
        assert r['producer']['sandbox_id']==sid,r
        if not peer or not alive(peer):continue
        try:
            fd=os.pidfd_open(peer['pid'])
        except ProcessLookupError:
            continue
        try:
            if alive(peer):
                signal.pidfd_send_signal(fd,signal.SIGKILL)
                peers.append(peer)
        finally:
            os.close(fd)
    deadline=time.monotonic()+10
    while any(alive(peer) for peer in peers):
        assert time.monotonic()<deadline,'owned holder did not exit'
        time.sleep(.05)
PY_HOLDER_CLEANUP
            then E2E_KEEP=1; status=1; fi
            if ! umount -- "$CHECKPOINT_ROOT"; then E2E_KEEP=1; status=1; fi
        else
            echo 'mount identity changed; preserving owned recovery state' >&2
            E2E_KEEP=1; status=1
        fi
    fi
    cleanup
    exit "$status"
}
trap holder_cleanup EXIT
mount -t tmpfs -o size=1g,mode=700 "checkpoint-holders-$RUN_KEY" "$CHECKPOINT_ROOT"
MOUNT_CREATED=1
MOUNT_ID=$(findmnt -rn -M "$CHECKPOINT_ROOT" -o ID)
[ -n "$MOUNT_ID" ] || fail 'mount identity missing'
printf '%s\t%s\n' "$MOUNT_ID" "$CHECKPOINT_ROOT" >"$CASE_OUT/mount-identity.txt"

# Quota is per-instance node policy carried by the checkpoint extension.
REQ_CHECKPOINT_HEADER='{"max_checkpoints":0}'
code=$(req POST /sandboxes "$AK" "{\"templateID\":\"$TEMPLATE\"}")
[ "$code" = 400 ] || fail "zero quota accepted: $code"
create_memory_guest() {
    local label=$1
REQ_RESOURCE_HEADER='{"capacity":{"cpu":1,"memory":"512MiB"},"allocatable":{"cpu":1,"memory":"512MiB"}}'
REQ_CHECKPOINT_HEADER='{"max_checkpoints":2}'
create_guest "{\"templateID\":\"$TEMPLATE\",\"timeout\":1200}"
unset REQ_RESOURCE_HEADER REQ_CHECKPOINT_HEADER
wait_sandbox_state "$SID" running 1200 || fail 'cold create did not run'
checkpoint_guest /bin/true
checkpoint_guest /bin/sh -c 'cat > /home/user/holder-memory.py <<'"'"'PY'"'"'
import hashlib,json,os,time
memory=bytearray(os.urandom(128*1024*1024));expected=hashlib.sha256(memory).hexdigest();counter=0;generation=0
while True:
    try:
        with open("/home/user/holder-generation") as f:wanted=int(f.read())
    except FileNotFoundError:wanted=generation
    if wanted!=generation:
        assert wanted==generation+1
        memory[:]=os.urandom(len(memory))
        expected=hashlib.sha256(memory).hexdigest();generation=wanted
    for offset in range(0,len(memory),4096):
        memory[offset]^=1;memory[offset]^=1
    assert hashlib.sha256(memory).hexdigest()==expected
    counter+=1
    with open("/home/user/holder-status.tmp","w") as f:json.dump({"hash":expected,"counter":counter,"generation":generation},f)
    os.replace("/home/user/holder-status.tmp","/home/user/holder-status")
    time.sleep(.2)
PY
nohup python3 /home/user/holder-memory.py >/home/user/holder-memory.log 2>&1 </dev/null &'
for _ in $(seq 1 100); do
    if checkpoint_guest /bin/cat /home/user/holder-status >"$CASE_OUT/memory-$label-before.json" 2>/dev/null; then break; fi
    sleep .2
done
python3 - "$CASE_OUT/memory-$label-before.json" <<'PY'
import json,sys
assert json.load(open(sys.argv[1]))['counter']>0
PY
cp "$CASE_OUT/memory-$label-before.json" "$CASE_OUT/memory-expected.json"
}
create_memory_guest initial
check_memory() {
    checkpoint_guest /bin/cat /home/user/holder-status >"$CASE_OUT/memory-$1.json"
    python3 - "$CASE_OUT/memory-expected.json" "$CASE_OUT/memory-$1.json" <<'PY'
import json,sys
a,b=(json.load(open(p)) for p in sys.argv[1:])
assert a['generation']==b['generation'] and a['hash']==b['hash'] and b['counter']>=a['counter'],(a,b)
PY
}
# Every successor must own fresh incompressible pages. Touching then restoring
# the same bytes can deduplicate the payload and accidentally settle a holder.
advance_memory() {
    checkpoint_guest python3 -c '
import json,os,pathlib,sys,time
wanted=int(sys.argv[1]);command=pathlib.Path("/home/user/holder-generation")
temporary=command.with_suffix(".tmp");temporary.write_text(str(wanted));os.replace(temporary,command)
deadline=time.monotonic()+30
while True:
    status=json.loads(pathlib.Path("/home/user/holder-status").read_text())
    if status["generation"]==wanted:print(json.dumps(status));break
    assert time.monotonic()<deadline,"guest did not publish the requested generation"
    time.sleep(.05)
' "$1" >"$CASE_OUT/memory-generation-$1.json" || {
        checkpoint_guest /bin/cat /home/user/holder-memory.log >&2 || true
        checkpoint_guest /bin/sh -c 'cat /home/user/holder-status /proc/meminfo; ps -eo pid,stat,rss,args; dmesg | tail -n 60' >&2 || true
        fail 'guest memory workload did not advance'
    }
    python3 - "$CASE_OUT/memory-expected.json" "$CASE_OUT/memory-generation-$1.json" <<'PY'
import json,sys
a,b=(json.load(open(p)) for p in sys.argv[1:])
assert b['generation']==a['generation']+1 and b['hash']!=a['hash'] and b['counter']>a['counter'],(a,b)
PY
    cp "$CASE_OUT/memory-generation-$1.json" "$CASE_OUT/memory-expected.json"
}

hold_payload_failure() {
    [ "$(findmnt -rn -M "$CHECKPOINT_ROOT" -o ID)" = "$MOUNT_ID" ] || fail 'mount identity changed before fault bound'
    python3 - "$CHECKPOINT_ROOT/$SID/checkpoint" "$CASE_OUT" "$1" <<'PY'
import json,os,pathlib,resource,subprocess,sys,time
from holder_records import captures,read_capture
root,out,label=pathlib.Path(sys.argv[1]),pathlib.Path(sys.argv[2]),sys.argv[3]
known={json.loads(p.read_text())['capture_path'] for p in out.glob('*-file-limit.json')}
paths=[pathlib.Path(r['capture_path']) for r in captures(root) if r['capture_path'] not in known]
assert len(paths)==1,paths
path=paths[0];r=read_capture(path);holder=r['holder']
def identity():
    parts=pathlib.Path(f"/proc/{holder['pid']}/stat").read_text().rsplit(')',1)[1].split()
    assert parts[0]!='Z' and int(parts[19])==holder['start_time'],'retired holder identity changed'
deadline=time.monotonic()+30
while True:
    r=read_capture(path)
    assert r['committed'] and r['runtime_retired'] and not r['file_ready'],'capture did not retain the new RAM obligation'
    identity()
    if label not in ('a', 'terminal-a') or 'no space left on device' in r.get('save_error',''):break
    assert time.monotonic()<deadline,'holder did not encounter the injected ENOSPC'
    time.sleep(.02)
# Bound only this exact, retired writer after observing the intended fault.
# This leaves metadata room for successors while preserving the original hard
# limit; neither the live VM nor a later holder inherits this soft limit.
old=resource.prlimit(holder['pid'],resource.RLIMIT_FSIZE);limit=1024*1024
assert old[0]==resource.RLIM_INFINITY or old[0]>limit,old
resource.prlimit(holder['pid'],resource.RLIMIT_FSIZE,(limit,old[1]))
(out/(label+'-file-limit.json')).write_text(json.dumps({'holder':holder,'previous':old,'soft_limit':limit,
    'capture_path':str(path),'checkpoint_id':r['checkpoint_id'],'memory_id':r['memory_id'],'observed_error':r.get('save_error','')}))
# Cumulative DIFF writes retain partial progress. The first writer in each
# fault phase must hit real ENOSPC; successors wait for that writer. Keep every
# exact holder bounded and add only metadata headroom, without discarding data.
if label in ('a', 'terminal-a'):
    volume=root.parent.parent
    v=os.statvfs(volume)
    subprocess.run(['mount','-o',f'remount,size={v.f_blocks*v.f_frsize+128*1024*1024}',str(volume)],check=True)
identity()
r=read_capture(path)
assert not r['file_ready'],r
assert os.statvfs(root).f_bavail*os.statvfs(root).f_frsize>=32*1024*1024
print('retired holder payload bounded:',label,flush=True)
PY
}
release_payload_failures() {
    python3 - "$CASE_OUT" <<'PY'
import json,pathlib,resource,sys
proofs=list(pathlib.Path(sys.argv[1]).glob('*-file-limit.json'));assert len(proofs)==4
for path in proofs:
    p=json.loads(path.read_text());h=p['holder']
    parts=pathlib.Path(f"/proc/{h['pid']}/stat").read_text().rsplit(')',1)[1].split()
    assert parts[0]!='Z' and int(parts[19])==h['start_time'],'retired holder identity changed'
    assert resource.prlimit(h['pid'],resource.RLIMIT_FSIZE)==(p['soft_limit'],p['previous'][1])
    resource.prlimit(h['pid'],resource.RLIMIT_FSIZE,tuple(p['previous']))
PY
}
python3 - "$CHECKPOINT_ROOT" "$FILLER" <<'PY'
import os,sys
v=os.statvfs(sys.argv[1]);amount=v.f_bavail*v.f_frsize-64*1024*1024
assert amount>0
with open(sys.argv[2],'wb') as f:os.posix_fallocate(f.fileno(),0,amount);os.fsync(f.fileno())
PY

ledger() { # expected pending count, active count, output label
    python3 - "$ORCH_BIN_DIR/node-ctl" "$WORK/sandbox-resource.sock" "$WORK/node-ctl.socket" \
        "$SID" "$1" "$2" "$CASE_OUT/$3.json" <<'PY'
import json,pathlib,subprocess,sys,time
node,socket,control,sid,pending,active,out=sys.argv[1:];deadline=time.monotonic()+20
pending,active=int(pending),int(active)
while True:
    accounts=[json.loads(p.read_text()) for p in pathlib.Path(socket+'.accounts').glob('*.json')]
    own=[r for r in accounts if r['sandbox_id']==sid]
    assert len(own)==1 and own[0]['version']==1,own
    entries=list(own[0]['clients'].values())
    held=[r for r in entries if r['role']=='holder' and r['phase']!='released' and r['memory_quota']>0]
    rows=json.loads(subprocess.check_output([node,'resource','list','--socket',socket],text=True)) or []
    pressure=json.loads(subprocess.check_output([node,'resource','pressure','--socket',control],text=True))
    current=[r for r in rows if r['sandbox_id']==sid and r['role']=='runtime' and r['phase']=='active']
    assert len({r['client_id'] for r in rows})==len(rows),'duplicate client charge'
    for r in entries:
        if r['role']=='holder':
            assert r['pool'] and r['split_source'],r
            source=own[0]['clients'][r['split_source']]
            assert source['role']=='runtime' and source['memory_quota']==0,source
            if r['phase']=='released':assert source['phase']=='released' and r['memory_quota']==0,r
    total=sum(r['allocatable_memory'] for r in rows)
    if len(held)==pending and len(current)==active and pressure['reserved_memory']==total:break
    assert time.monotonic()<deadline,{'expected_held':pending,'held':held,'current':current,'reserved':pressure['reserved_memory'],'sum':total}
    time.sleep(.1)
report={'sid':sid,'active_bytes':sum(r['allocatable_memory'] for r in current),
 'retained_bytes':sum(r['memory_quota'] for r in held),'node_reserved_bytes':pressure['reserved_memory'],
 'captures':[{'client_id':r['client_id'],'memory':{'bytes':r['memory_quota']},'phase':r['phase'],'source':r['split_source']} for r in held]}
json.dump(report,open(out,'w'),indent=2)
PY
}
named_pause() { # label; leaves exact selected ID in NAMED_ID
    code=$(req POST "/sandboxes/$SID/pause" "$AK" '{"memory":true,"checkpoint":true}')
    [ "$code" = 200 ] || { cat "$WORK/resp.body"; fail "named pause $1=$code"; }
    cp "$WORK/resp.body" "$CASE_OUT/pause-$1.json"
    NAMED_ID=$(json_field "$WORK/resp.body" checkpointID)
    wait_paused_cleanup "$SID" 300 || fail 'ordinary RunDir cleanup waited for holder'
    [ ! -e "$EXECUTE_RUN_ROOT/sandboxes/$SID" ] || fail 'RunDir retained by holder'
}
named_pause a
A=$NAMED_ID
hold_payload_failure a
ledger 1 0 a-paused
resume_checkpoint_guest 0
check_memory b
ledger 1 1 b-running
advance_memory 1
named_pause b
B=$NAMED_ID
hold_payload_failure b
ledger 2 0 b-paused

# Restart with less headroom than R1+R2+B. Accepted Connect may be starting,
# but it must not enter business execution or create an uncharged candidate B.
stop_orchestrator
python3 - "$WORK/config.yaml" "$CASE_OUT/b-paused.json" <<'PY'
import json,sys,yaml
p=sys.argv[1];cfg=yaml.safe_load(open(p));r=json.load(open(sys.argv[2]))
saved=r['captures'][-1]['memory']['bytes'];reserve=1024*1024*1024
cfg['resource_listen']['resources']['physical_memory']=str(r['retained_bytes']+saved//2+reserve)
yaml.safe_dump(cfg,open(p,'w'),sort_keys=False)
PY
start_orchestrator "$WORK/orch-limited.log"
ledger 2 0 recovered-limited
code=$(req POST "/sandboxes/$SID/connect" "$AK" '{"timeout":1200}')
case "$code" in 200|503|429) ;; *) cat "$WORK/resp.body"; fail "limited Connect=$code" ;; esac
sleep 3
[ "$(sandbox_state "$SID")" != running ] || fail 'insufficient pool entered business running'
ledger 2 0 admission-blocked
if timeout -k 1s 3 "$BIN/sandbox-ctl" exec --path-id "$SID" --run-root "$EXECUTE_RUN_ROOT/sandboxes" -- /bin/true >"$CASE_OUT/blocked-exec.log" 2>&1; then
    fail 'business exec succeeded without B headroom'
fi
stop_orchestrator
python3 - "$WORK/config.yaml" <<'PY'
import sys,yaml
p=sys.argv[1];c=yaml.safe_load(open(p));c['resource_listen']['resources']['physical_memory']='auto';yaml.safe_dump(c,open(p,'w'),sort_keys=False)
PY
start_orchestrator "$WORK/orch-recovered.log"
# Pressure hysteresis is persisted across restart. Wait for the real policy to
# leave its restrictive zone after restoring capacity; do not change its timers.
for _ in $(seq 1 100); do
    "$ORCH_BIN_DIR/node-ctl" resource pressure --socket "$WORK/node-ctl.socket" >"$CASE_OUT/recovered-pressure.json"
    if python3 - "$CASE_OUT/recovered-pressure.json" <<'PY'
import json,sys
p=json.load(open(sys.argv[1]));raise SystemExit(0 if p['zone']=='green' else 1)
PY
    then break; fi
    sleep 1
done
python3 - "$CASE_OUT/recovered-pressure.json" <<'PY'
import json,sys
p=json.load(open(sys.argv[1]));assert p['zone']=='green',p
PY
ledger 2 0 recovered-headroom
if [ "$(sandbox_state "$SID")" = paused ]; then resume_checkpoint_guest 0; fi
wait_sandbox_state "$SID" running 1200 || fail 'recovery did not admit one candidate'
check_memory c
ledger 2 1 c-running
code=$(req POST "/sandboxes/$SID/pause" "$AK" '{"memory":true,"checkpoint":true}')
[ "$code" = 409 ] && [ "$(sandbox_state "$SID")" = running ] || fail 'quota did not reject before freeze'
advance_memory 2
pause_checkpoint_guest snapshot 0
hold_payload_failure c
ledger 3 0 c-paused

# Name deletion frees one slot, while descendants keep A's backend available.
code=$(req DELETE "/sandboxes/$SID/checkpoints/$A" "$AK")
[ "$code" = 204 ] || fail "delete A name=$code"
python3 - "$WORK/lib/node-ctl.db" "$SID" "$A" "$B" "$CHECKPOINT_ROOT/$SID/checkpoint" <<'PY'
import json,pathlib,sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 assert db.execute('select max_checkpoints from sandboxes where id=?',(sys.argv[2],)).fetchone()==(2,)
 assert db.execute('select checkpoint_id from sandbox_checkpoints where sandbox_id=?',(sys.argv[2],)).fetchall()==[(sys.argv[4],)]
from holder_records import captures
records=captures(sys.argv[5])
assert len(records)==3 and all(not r['file_ready'] for r in records)
assert not next(r for r in records if r['checkpoint_id']==sys.argv[3]).get('deleted'),'descendant lost its parent'
PY
resume_checkpoint_guest 0
check_memory d
ledger 3 1 d-running
# The same-directory memory restore must carry the complete predecessor group,
# even after A loses its named retention and later disks are already local.
python3 - "$CHECKPOINT_ROOT/$SID/checkpoint" "$A" "$B" "$CASE_OUT/parent-retention.json" <<'PY'
import json,pathlib,sys
records={r["id"]:r for p in pathlib.Path(sys.argv[1],".holder").glob("*.json") for r in [json.loads(p.read_text())]}
groups={r["origin"]["descriptor"]["checkpoint_id"]:(r,r["origin"]["descriptor"]) for r in records.values() if r["origin"]["kind"]=="checkpoint"}
ar,a=groups[sys.argv[2]];br,b=groups[sys.argv[3]]
assert not ar.get("deleting") and not ar.get("deleted"),"pending successor lost predecessor group"
# Runtime refs are resolved absolute locators; manifest refs are relative and
# may carry runtime attributes. Compare the actual protected S/E files.
def local_path(ref):
 assert ref.startswith("file://"),ref
 path=pathlib.Path(ref[7:].split("@",1)[0])
 return path if path.is_absolute() else pathlib.Path(sys.argv[1],path)
parents=b.get("parents",[])
pathlib.Path(sys.argv[4]).write_text(json.dumps({"predecessor":a,"successor":b},indent=2))
assert any(all(local_path(p[k]).samefile(local_path(a[k])) for k in ["sandbox_ref","snapshot_ref"]) for p in parents),("memory restore lost whole-capture parent",parents,a["sandbox_ref"],a["snapshot_ref"])
assert not records[b["memory"]["id"]].get("complete"),"memory fault ended before retention check"
for g in [a,b]:
 for disk in g["disks"]:
  r=records[disk["id"]]
  assert r.get("complete") and not r.get("deleting") and not r.get("deleted"),"pending memory lost predecessor disk"
PY
advance_memory 3
named_pause d
hold_payload_failure d
ledger 4 0 d-paused
stop_orchestrator
start_orchestrator "$WORK/orch-four-holders.log"
ledger 4 0 four-recovered
# Four independently changed 512 MiB captures can exceed the original 1 GiB
# fault volume. End the storage fault with room for every complete payload;
# only then restore each holder's original per-file limit.
[ "$(findmnt -rn -M "$CHECKPOINT_ROOT" -o ID)" = "$MOUNT_ID" ] || fail 'mount identity changed before fault release'
mount -o remount,size=3g "$CHECKPOINT_ROOT"
[ "$(findmnt -rn -M "$CHECKPOINT_ROOT" -o ID)" = "$MOUNT_ID" ] || fail 'fault release replaced the mount'
rm -f -- "$FILLER"
release_payload_failures
settled=0
for _ in $(seq 1 300); do
    if python3 - "$CHECKPOINT_ROOT/$SID/checkpoint" "$NAMED_ID" <<'PY'
import json,pathlib,sys
from holder_records import captures
records=captures(sys.argv[1])
assert len(records)==4
# Obsolete versions may already be collected after their successors become
# local. A complete newest version proves the predecessor save chain finished;
# collection intentionally clears completion on the older tombstones.
latest=next(r for r in records if r['checkpoint_id']==sys.argv[2])
raise SystemExit(0 if latest['file_ready'] and not latest['deleted'] and
                all(r['file_ready'] or r['deleted'] for r in records) else 1)
PY
    then settled=1; break; fi
    sleep 1
done
[ "$settled" = 1 ] || fail 'pending captures did not finish localization'
ledger 0 0 all-settled
resume_checkpoint_guest 0
check_memory final
ledger 0 1 final-running
# Start terminal cancellation in a fresh instance. GC of the first instance's
# superseded cumulative versions can otherwise free blocks after filling the
# volume, allowing a supposed blocked save to finish. Wait for its full deletion
# before creating the new guest and measuring the storage fault budget.
code=$(req DELETE "/sandboxes/$SID" "$AK")
[ "$code" = 204 ] || fail "settled-holder delete=$code"
wait_sandbox_state "$SID" missing 120 || fail 'settled sandbox deletion did not finish'
create_memory_guest terminal
# Terminal deletion must cancel every pending save before waiting for its unit;
# serial SIGTERM waits would consume 20 seconds per detached holder.
python3 - "$CHECKPOINT_ROOT" "$FILLER" <<'PY'
import os,sys
v=os.statvfs(sys.argv[1]);amount=v.f_bavail*v.f_frsize-64*1024*1024
assert amount>0
with open(sys.argv[2],'wb') as f:os.posix_fallocate(f.fileno(),0,amount);os.fsync(f.fileno())
PY
advance_memory 1
pause_checkpoint_guest snapshot 0
hold_payload_failure terminal-a
ledger 1 0 terminal-a-paused
resume_checkpoint_guest 0
check_memory terminal-b
advance_memory 2
pause_checkpoint_guest snapshot 0
hold_payload_failure terminal-b
ledger 2 0 terminal-b-paused
code=$(req DELETE "/sandboxes/$SID" "$AK")
[ "$code" = 204 ] || fail "pending-holder delete=$code"
wait_sandbox_state "$SID" missing 120 || {
    # Preserve the failure boundary before cleanup releases the storage fault.
    # Emit lifecycle facts only; configuration, tokens and payload stay private.
    python3 - "$CHECKPOINT_ROOT/$SID/checkpoint" "$SID" "$RUNNER_PREFIX" <<'PY'
import json,pathlib,re,subprocess,sys
root,sid,prefix=pathlib.Path(sys.argv[1]),sys.argv[2],sys.argv[3]
assert re.fullmatch(r'sandbox-runner-[A-Za-z0-9_-]+@',prefix)
from holder_records import captures
fields=('checkpoint_id','memory_id','holder_cid','runtime_cid','deleted','runtime_retired','file_ready')
units=set()
for r in captures(root):
    if r['producer']['sandbox_id']!=sid:continue
    run=r['producer']['run_id']
    print('terminal-capture',json.dumps(dict(run_id=run,**{k:r.get(k,False) for k in fields})),flush=True)
    if re.fullmatch(r'sr-[0-9a-f-]{36}',run):units.add(prefix+run+'.service')
for unit in sorted(units):
    print('terminal-unit',unit,flush=True)
    subprocess.run(['systemctl','show',unit,'--property=ActiveState,SubState,Result,ExecMainPID,ExecMainCode,ExecMainStatus,TimeoutStopUSec'],timeout=5,check=False)
    subprocess.run(['journalctl','-u',unit,'_COMM=systemd','--no-pager','-n','12','-o','short-precise'],timeout=5,check=False)
PY
    grep -F -e 'terminal holder cancellation unavailable' \
        -e 'sandbox delete cleanup incomplete' \
        -e 'sandbox delete worker retirement failed' "$WORK/orch-four-holders.log" || true
    fail 'terminal cleanup did not converge after holder cancellation'
}
python3 - "$WORK/sandbox-resource.sock.accounts" "$SID" <<'PY'
import json,pathlib,sys
accounts=[json.loads(p.read_text()) for p in pathlib.Path(sys.argv[1]).glob('*.json') if json.loads(p.read_text())['sandbox_id']==sys.argv[2]]
assert len(accounts)==1 and all(r['phase']=='released' and r['memory_quota']==0 for r in accounts[0]['clients'].values()),accounts
PY
echo "PASS multiple holders, complete ledger, recovery/admission, quota and terminal cleanup ($CHECKPOINT_HOLDER_FORMAT)"
