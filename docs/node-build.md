[English](node-build.md) | [简体中文](node-build_zh.md)

<a id="overview"></a>

# Template Build

Build and publish a template from an application image. The [node guide](node.md) covers shared processes and credentials. In a cluster, [Registry](cluster.md) handles Build placement.

**Read by task:** [Build input model](#build-input-model) · [Run a Build](#client-workflow) · [Artifacts](#artifact-identity) · [API](#build-api) · [Configure](#build-configuration) · [Worker handoff](#task-handoff) · [Publish](#execution-and-publication) · [Recover](#recovery)

<a id="build-input-model"></a>

## Build input model

The Build service accepts structured inputs; it is not a Docker daemon and does not parse a Dockerfile or build context on the server. A Build starts from an existing OCI image (`fromImage`) or a published template (`fromTemplate`), then optionally runs the supplied `steps` and application start/ready commands. Client tooling must turn a Dockerfile workflow into the supported inputs before submitting the Build; do not send a Dockerfile and expect the Node to execute it.

| Input | What it does | Operational requirement |
|---|---|---|
| `fromImage` | Pull an existing OCI image as the build source. | The image must be reachable from the Build guest. Pin production inputs by digest and configure tenant registry credentials when needed. |
| `fromTemplate` | Start from an existing canonical Image, Sandbox E or Snapshot S artifact. | Retain the canonical TemplateID, its artifact dependency closure and the tenant keys. Snapshot S is used to locate its paired E; Build does not restore the source VM's memory. |
| `steps` | Run the structured build steps in the Build guest. | Steps execute fully; there is no step cache. `force` does not enable or bypass a cache. |
| `COPY` / `ADD` context | Transfer files into the Build root filesystem. | Configure `builder.files_storage`; negotiate each context with `GET /templates/{tid}/files/{hash}` directly on the Node that owns the Build (the cluster Router does not expose this upload-negotiation endpoint), then upload bytes directly to its presigned object-storage URL before Trigger. The control API does not proxy context bytes. Missing storage returns 501; missing uploaded context is rejected before execution. Only one source/destination pair is supported per COPY operation. |
| `startCmd` / `readyCmd` | Initialize the application and determine readiness for an S target. | These commands affect target selection when no explicit target is registered; see [target-aware execution](#execution-and-publication). |

The [client recipe](#client-workflow) below deliberately uses a prebuilt, digest-pinned `APP_IMAGE` and needs no COPY storage. The [Build API](#build-api) and [COPY upload endpoint](node-api.md#build-api) describe the separate context-upload path. The e2b CLI handles Dockerfile conversion/build steps on the client side; the Node receives the resulting structured Build request, not the Dockerfile itself.

<a id="client-workflow"></a>

## Client recipe for explicit Image, E and S

Use an already configured Node/API key/TLS trust and a reachable, native-architecture
`APP_IMAGE` pinned by digest. The image already contains your application. Reuse
Node's registry credentials; this recipe needs no COPY bucket. The [Build API](#build-api) defines registration, trigger and status. This HTTP recipe selects an explicit target through the Register Header. The project's pinned E2B Python 2.25.1 supports the auto flow,
and shares `headers` across Register and Trigger. Trigger accepts an unchanged
`X-Kuasar-Sandbox-Network` and a Builder header containing only the already
registered `target` as **equality assertions**. It cannot add or change those
inputs. Other Sandbox configuration headers remain registration-only, and
Trigger rejects nonempty `metadata`. The separate HTTP calls below send configuration only on
Register and source/build steps on Trigger.

| What the application needs | `BUILD_KIND` | Inputs for this recipe |
|---|---|---|
| Image layers for a later cold start | `img` | Supply the application image and omit start and ready commands. |
| A cold-start template E with disk and portable configuration | `sbx` | Select a Sandbox without memory. The template can carry a declared or inherited workspace. |
| A snapshot S with initialized memory | `snp` | Set `APP_START` and `APP_READY` so the build can start the application and wait for readiness. |

The recipe registers an explicit target with the `e2b` profile. For this profile, a Build without workspaces or an explicit target produces S when either effective start or ready command is nonempty, and Image when both are empty. Select an explicit Sandbox target for a declared or inherited workspace. The example requests 2 vCPUs and 6,144 MiB of execution memory. Size the request for your workload and check admission on your Node.

For native egress or another nondefault transit path, set `KUASAR_NETWORK_JSON`
to the deployment's [network object](sandbox-lifecycle.md#network-and-egress)
before running this recipe. For example, an Area 7 deployment needs
`{"transit_gateway_ip":"192.0.2.10","transit_geneve_vni":7}` with the actual
reachable egress underlay address in place of `192.0.2.10`. Add the deployment's
DNS settings when node defaults do not provide a working resolver. The example
sends this object on **Register only**. Trigger receives source and build steps,
not general configuration headers. Sandbox E/S outputs retain their logical
network; an Image output supplies the Build's network but does not turn that
network into an image-level sandbox default.

Check the local inputs for the chosen target before registering. Registration consumes node registration capacity. Save both returned handles so you can inspect or clean up this registration if the client exits.

```python
import json, os, time, urllib.request
if not __debug__:
    raise RuntimeError("Run this recipe without Python optimization (-O/-OO or PYTHONOPTIMIZE).")

def required(name):
    value = os.environ.get(name)
    if value is None or not value.strip():
        raise ValueError(f"Set {name} before registering a Build")
    return value

api = required("E2B_API_URL").rstrip("/")
key = required("E2B_API_KEY")
targets = {
    "img": {"kind": "image"},
    "sbx": {"kind": "sandbox", "memory": False},
    "snp": {"kind": "sandbox", "memory": True},
}
kind = required("BUILD_KIND")
if kind not in targets:
    raise ValueError("BUILD_KIND must be img, sbx or snp")
trigger = {"fromImage": required("APP_IMAGE")}
if kind == "snp":
    trigger.update(startCmd=required("APP_START"), readyCmd=required("APP_READY"))

def call(method, path, body=None, extra=None):
    headers = {"X-API-KEY": key, "Content-Type": "application/json"}
    if os.environ.get("KUASAR_GROUP"):
        headers["X-Kuasar-Sandbox-Group"] = os.environ["KUASAR_GROUP"]
    headers.update(extra or {})
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(api + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=30) as response:
        raw = response.read()
        return json.loads(raw) if raw else None

register_headers = {"X-Kuasar-Sandbox-Builder": json.dumps({"target": targets[kind]})}
if os.environ.get("KUASAR_NETWORK_JSON"):
    network = json.loads(os.environ["KUASAR_NETWORK_JSON"])
    if not isinstance(network, dict):
        raise ValueError("KUASAR_NETWORK_JSON must be a JSON object")
    register_headers["X-Kuasar-Sandbox-Network"] = json.dumps(network)
registered = call("POST", "/v3/templates",
    {"name": "explicit-example", "profile": "e2b", "cpuCount": 2, "memoryMB": 6144},
    register_headers)
tid, bid = registered["templateID"], registered["buildID"]
print("Registration:", tid, "Build:", bid, flush=True)
print(f"Status: GET /templates/{tid}/builds/{bid}/status", flush=True)
print(f"Remove an unused registration: DELETE /templates/{tid}", flush=True)
call("POST", f"/v2/templates/{tid}/builds/{bid}", trigger)
deadline = time.monotonic() + 900
while True:
    status = call("GET", f"/templates/{tid}/builds/{bid}/status")
    assert status["buildID"] == bid
    if status["status"] == "error":
        raise RuntimeError("Build failed; inspect this build's status/logs")
    if status["status"] == "ready":
        assert status["profile"] == "e2b" and status["kind"] == kind
        assert status["target"]["kind"] == targets[kind]["kind"]
        assert status["target"].get("memory", False) == targets[kind].get("memory", False)
        assert status["templateID"].startswith(f"e2b-{kind}-")
        print("Canonical template:", status["templateID"])
        break
    if time.monotonic() >= deadline:
        raise TimeoutError("Polling stopped; build may still run. Use cancel/status with saved handles.")
    time.sleep(2)
```

On success, create with the canonical ID and verify application commands/files;
for S additionally pause/connect and compare state. Use the [first application walkthrough](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/templates.md#first-application).
A client polling timeout does not cancel execution. Retain `tid/bid`, inspect the
phase/reason and use [Cancel and delete a Build record](#cancel-and-delete-a-build-record) Cancel/DELETE until ownership cleanup is complete. Do not
repeat an ambiguous Trigger blindly. Deleting a Build row does not delete remote
artifacts; retain canonical IDs and parent/key dependencies separately. Older
Release binaries must be checked against their packaged contract before using
these current-main target options.

<a id="artifact-identity"></a>

## Template IDs and artifact authority

| Handle | Where to use it |
|---|---|
| Transient TemplateID and BuildID from Register | Use the original pair to trigger, query status or cancel. To discard an unused registration, delete its transient TemplateID. |
| Canonical TemplateID from successful status | Create a sandbox from this ID. Retain it along with the artifacts and keys it depends on. The Build record has its own lifetime. |

After a Trigger or polling timeout, query status with the original handles. For active work, choose Cancel or explicitly request cancellation and deletion. See [Cancel and delete a Build record](#cancel-and-delete-a-build-record) for the meaning of 202 and the terminal outcome.

```
persist  templateID = <profile>-<kind>-<base64url(canonical-portable-ref)>
                                            profile∈{e2b,bare}; kind∈{img,sbx,snp}
transient templateID = transient-<registration-id>  Retain for Build status, cancellation and record deletion
```

- **Persistent IDs are self-describing.** Their payload is canonical manifest:// or a content-identified located file ref, e.g. `file://<digest>.image@digest:<digest>@location:<name>`; encrypted tarstreams use @hmac, Bundles use @manifest. Runtime parses profile, kind (img cold image, sbx cold Sandbox E, snp memory Snapshot S) and portable ref. Connect may explicitly cold-start an snp source, while that template's default is memory. Unlocated local refs, host absolute paths, noncanonical refs or mismatched artifact kinds fail.
- **Transient IDs** originate at registration. Build completion returns a persistent ID and stores names/aliases against that Build. Later launches use the persistent ID. Status, transient ID, name/alias and node-local list exist only during terminal-row retention.
- **There is no templates table.** TemplateID encodes profile/kind/ref; its artifact remains long-term launch authority. Builds hold execution and short-lived status/index/aliases, not a template catalog. After terminal-row deletion, canonical IDs still create img/sbx/snp sandboxes and serve directly as later fromTemplate. [Snapshot promotion](sandbox-lifecycle.md#capture-and-pause) likewise requires no Build row.

<a id="build-api"></a>

## Build API

For all Build methods, paths and responses on a node, see the [Node HTTP API reference](node-api.md#build-api).

The Node API implements these e2b Build endpoints for SDK `Template.build` and the CLI. The cluster Router supports registration, trigger, status, cancel and deletion. Use the owning Node for COPY upload negotiation or to list its ready templates. See [cluster client access](cluster.md#client-access) and [target-aware execution](#execution-and-publication).

| Operation | Method and path | Contract |
|---|---|---|
| Register | POST /v3/templates → 202 | Body accepts name/tags/profile?/cpuCount/memoryMB/metadata?/envVars?. CPU/memory define immutable Build.Resources for admission and A/B sandbox specifications; final target Sandbox resources are resolved independently. X-Kuasar-Sandbox-Builder.resources may assert identical CPU/memory and add storage; disagreement returns 400. Builder target is register-only immutable input. X-Kuasar-Sandbox-Resource configures final template resources, not A/B. Profile defaults e2b and accepts e2b/bare. Response exposes the requested target. A workspace declaration requires an explicit Sandbox target |
| Trigger | POST /v2/templates/{tid}/builds/{bid} → 202 | fromImage/fromTemplate/fromImageRegistry username/password/steps/startCmd/readyCmd. Only one registered→waiting transition. Compatibility cpuCount/memoryMB may only assert registration values; increase/decrease returns 400 before credential/COPY/queue side effects. Trigger may repeat the registered Network or a Builder header containing only the registered target as equal-value assertions. A missing registration value or a mismatch returns 400 before Hook/COPY/credential/queue effects. Other Builder options, Resource and other configuration headers, and nonempty Trigger metadata remain rejected. Insufficient execution capacity leaves FIFO waiting on the fixed node |
| Status | GET /templates/{tid}/builds/{bid}/status | SDK fields, requested target, terminal derived kind, canonical resources cpuMilli/memoryBytes/storageBytes, cancelRequested/deleteRequested, executionClaimed/runID/storageEnforcement and phase name/sandboxID. In-progress SDK status remains building while retaining internal phase/claim details |
| Files | GET /templates/{tid}/files/{hash} → 201 | Available on the Node API. Resolve tid→Build→owner, then return present/url. present skips duplicate upload; URL is a direct-bucket presigned PUT, never bytes through control plane. No files_storage returns 501; missing/non-owned tid returns 404 ([Target-aware execution and publication](#execution-and-publication)) |
| List | GET /templates | Tenant's ready templates with persistent templateID, immutable profile, requested target and resolved artifact kind |

<a id="cancel-and-delete-a-build-record"></a>

### Cancel and delete a Build record

Cancel stops execution and cleans local resources while retaining the diagnostic Build row. DELETE removes exactly one Build row and its owned database data. Both use existing Build authentication and ownership checks, without registration or execution admission, including when capacity is full. These are project extensions to the E2B-style API; DELETE does not remove remote templates or artifacts.

```http
POST /templates/{transientID}/builds/{buildID}/cancel
DELETE /templates/{transientID}
DELETE /templates/{transientID}?cancel=true
DELETE /templates/{transientID}
X-Kuasar-Sandbox-Builder: {"cancel":true}
```

No request body is needed. Cancel accepts no Query options or Builder Header, including through the local admin endpoint. Only the transient TemplateID returned by registration is accepted, including the current standalone UUID and cluster random-ID forms. Canonical/PersistID, name, alias, remote reference and malformed transient IDs return 400. A valid missing or non-owned identity returns 404; Cancel also requires both path IDs to identify the same row. Keep the registration ID even when List displays the successful canonical ID.

DELETE resolves `Header.cancel > Query.cancel > false` by field presence. An absent Header or `{}` preserves Query; `{"cancel":false}` overrides `?cancel=true`, and `{"cancel":true}` overrides `?cancel=false`. Both inputs are independently validated before merging, so an invalid lower-priority value still returns 400. Query `cancel` must occur once with exactly `true` or `false`. The Header must occur once and contain one JSON object with only `cancel`, if provided. Empty Header, null, arrays, duplicate/unknown keys, non-boolean values, second JSON values and trailing content are rejected. This action parser is separate from BuildOptions: cancel never enters builder_json or metadata, Register/Trigger reject it, and DELETE rejects target/resources/referer/registry. There is no force or artifact deletion option.

| Durable condition | Cancel | DELETE | DELETE with cancel=true |
|---|---|---|---|
| registered/waiting, no execution or cleanup owner | 204, error row retained | 204, row deleted atomically against claim | Same |
| Any execution/cleanup owner, no previous delete intent | 202, cancel persisted | 409, no change | 202, cancel and delete persisted together |
| Previously accepted delete still incomplete | 202, intent retained | 202, intent retained | 202, intent retained |
| ready/error, entirely owner-free | 204, existing result retained | 204, row deleted | Same |
| Row missing, non-owned, or Cancel ID mismatch | 404 | 404 | 404 |

Ownership includes claim before RunID/owner preparation, assignment, host preparation, active phases and accepted results awaiting cleanup. A cancelled Build with unfinished cleanup still has ownership. Waiting alone does not require cancel=true. Repeated requests preserve the first timestamps and can only strengthen intent.

Cancel 204 means execution and cleanup are complete; its row remains unless another operation deleted it. DELETE 204 means the node row and owned database data are actually gone and all execution/local cleanup ownership is released. A 202 is returned only after durable intent commit. DELETE 202 provides a relative `Location: /templates/{transientID}/builds/{buildID}/status`. Poll that existing endpoint: `cancelRequested` and `deleteRequested` describe progress alongside `executionClaimed`; SDK status remains building/ready/error. Final deletion yields 404. Network errors and 5xx are not completion. A later request for an already deleted row returns 404; no tombstone preserves 204.

`node-ctl builder cancel <build-id>` and `node-ctl builder delete <transient-template-id> [--cancel]` invoke the same Core operations through the local admin socket. `node-ctl builder status` shows the Build identities, intents, claims and resource vectors behind usage.

<a id="build-configuration"></a>

## Build configuration

These Conductor configuration fields govern the Build service. Shared process, path and credential configuration remains in [node.md](node.md#conductor-configuration).

| Field | Default | Meaning |
|---|---|---|
| `units.builder_pools` | Absent | Independent entries support `name`, `resource_pool`, `unit`, `size`, `capacity` and `priority`. `size` is the idle target; zero starts on demand. Absent uses legacy `builder` / `builder_pool_size` (defaults `sandbox-builder@.service` / `0`). The [resource-pool contract](node-resource.md#resource-pools) owns placement/capacity; [Node configuration](node.md#conductor-configuration) owns shared dir/install/pool_wait_timeout and legacy-list conflicts |
| `builder.admission.execution.max_builds` | `2` | Maximum simultaneous durable execution claims |
| `builder.admission.execution.resources.{cpu,memory,storage}` | Unlimited | Aggregate execution admission vector; no service/slice CPU or memory policy. V1 storage is admission accounting only |
| `builder.admission.registration` | Entire resolved execution block | Registration limits for registered/waiting/building Builds without cancel/delete intent. An explicit block does not inherit missing fields; each finite dimension must be at least execution's |
| `builder.registration_ttl` / `.queue_ttl` | `1h` / `30m` | Durable expiry for untriggered registered and queued waiting Builds; terminal rows remain queryable but release registration usage |
| `builder.terminal_ttl` | `24h` | Positive Go duration retaining ready/error history after cleanup and release of execution/runtime/result ownership |
| `builder.insecure_registry` | `false` | Allow plaintext HTTP for base-image pulls, e.g. a local development registry |
| `builder.platform` | Empty | Pull platform, e.g. linux/amd64 |
| `builder.image_uri_mask` | Empty | Client-pushed image naming convention with templateID/buildID placeholders; match CLI E2B_IMAGE_URI_MASK. Used when trigger omits fromImage; must be reachable inside Build guests ([Target-aware execution and publication](#execution-and-publication)) |
| `builder.referer` | Disabled | fromImage OCI Referrers cache: enabled defaults false; fallback/writeback true. Public owner desc is required when enabled; empty key equals desc; validity is optional Go duration. Request Builder options may further disable lookup/writeback, never enable disallowed behavior ([Sandbox configuration propagation](sandbox-lifecycle.md#request-configuration), [Target-aware execution and publication](#execution-and-publication)) |
| `builder.diff_template` | — | Template reference for a new ext4 pull-cache, steps and export-scratch disk, e.g. `mkfs://ext4?size=8GiB`. Accepts the shared [template reference syntax](node.md#diff-template-references), including legacy bare paths; suggested capacity is at least three times the largest expected image |
| `builder.{pull,step,ready,total}_timeout_sec` | `600`/`600`/`120`/`1800` | Guest pull/flatten, each RUN step, readyCmd polling and whole Build. Step budget also reaches the guest as Connect-Timeout-Ms. Ready polling interval is 2s; absent readyCmd waits 20s. The unit sets no TimeoutStartSec; fencing/host cleanup has a separate 60-second window ([Persistence, recovery and retention](#recovery)) |
| `builder.files_storage` | Empty | COPY context S3/OBS storage: endpoint/region/bucket (required)/prefix/access_key/secret_key/force_path_style/presign_expiry. Empty returns 501 for COPY. Conductor only presigns/HEADs. Custom Runtime credentials override YAML/AWS defaults, support session token/expiry/refresh and never fall back after error. force_path_style defaults false; versitygw/minio use true. PUT expiry defaults 1h; GET uses total+5m. Local deployments may use versitygw ([Target-aware execution and publication](#execution-and-publication)) |

For independent NUMA budgets, use [resource pools and placement](node-resource.md#resource-pools); [Node NUMA deployment](node.md#numa-deployment-with-multiple-pools) gives the setup and verification order, including migration from placement-only templates. Validate effective placement and cross-pool recovery on the actual host. Builder placement follows global execution admission and can change its preparation worker before final launch when authoritative artifact Capacity becomes known. All A/B/C phases that actually execute stay under one Builder unit and its selected resource pool. Builder `size` is a prewarm target; optional worker `capacity` bounds slots, while resource-pool capacity and allocatable budget are separate. Later Sandboxes created from the output select their own runner; an artifact does not pin them to the Build host's NUMA node.

The Builder schema replaces these legacy names without aliases:

```text
builder.max_concurrent -> builder.admission.execution.max_builds
builder.cpu_quota      -> builder.admission.execution.resources.cpu
builder.memory_max     -> builder.admission.execution.resources.memory
builder.vcpu/memory    -> Removed; A/B phases derive from immutable Build.Resources
```

An explicit registration block does not inherit omitted execution dimensions; an absent block inherits the entire resolved execution block. Only incompatible development databases missing the current schema marker require rebuild. Additive migrations for supported schemas and the no-dual-reader boundary are defined in [Persistence, recovery and retention](#recovery).

<a id="request-scoped-builder-input"></a>

### Request-scoped Builder input

Build registration additionally accepts build-only kuasar-sandbox.builder / X-Kuasar-Sandbox-Builder:

```json
{
  "target":{"kind":"sandbox","memory":false},
  "resources":{"cpu":4,"memory":"8GiB","storage":"64GiB"},
  "referer":{"enabled":false,"writeback":false}
}
```

A build that declares at least one workspace or inherits one from its source template requires an explicit `builder.target` at registration. Set `{"kind":"sandbox","memory":false}` for a disk-only template or `{"kind":"sandbox","memory":true}` to capture memory. Omitting `target` or choosing Image fails even when start/ready commands are present. An empty workspace array leaves automatic selection available if the source also has no workspaces.

For an `e2b` Build without workspaces, omitting the target selects memory Sandbox when either effective start/ready command is nonempty, including defaults inherited from E. Otherwise it selects Image. For `bare`, Register validates an omitted target as Image. Trigger rejects nonempty `startCmd` or `readyCmd` for that profile. For an explicit Sandbox target, omitting `memory` means false. Explicit null, unknown or duplicate fields, and `image+memory:true` are invalid. An explicit Image conflicts with explicit trigger start/ready and ignores inherited source commands.

Build resources govern execution/admission only; referer/registry govern this Build. Parsed target/build-only fields leave template metadata and persist in builds.builder_json, never in later create/resume runtime config.

Create and Register share the typed parser for resource/network/traffic/launch/init/mounts/files/metadata, `envVars` and instance options; namespace fields and Header/metadata merge rules remain in [Sandbox configuration propagation](sandbox-lifecycle.md#request-configuration). Register always rejects `kuasar-sandbox.identity`, tenant-supplied node-managed cluster metadata, `restore` and `autoPauseMemory`. The removed top-level Build Register `secure` input returns HTTP 400 whenever present, including false or null; it is not a Build security mode. Build runtime inputs use `builds.metadata_json`; build-only input uses `builds.builder_json`. They serve this execution and artifact generation, not long-term canonical TemplateID lookup. Trigger cannot replace any registered configuration. Only the repeated Network and Builder target headers described above are accepted as assertions; other general metadata/headers remain rejected. Network assertions use the known JSON schema, reject duplicate/unknown fields and null, and compare normalized values rather than JSON whitespace or object-key order. Builder target assertions require the canonical `target`, `kind` and `memory` field names; case aliases and conflicting spellings are rejected. These assertions remain core-owned across extension Hooks.

- At synchronous admission, a known Image target rejects any remaining normalized Sandbox resource/traffic/launch/init/mounts/files/metadata/checkpoint/MMDS namespace, nonempty `envVars`, nonzero credential overrides or explicit MMDS routes/secrets. Ordinary metadata labels and Build execution resources remain allowed; empty `envVars` alone is not a rejection condition.
- Every target accepts `X-Kuasar-Sandbox-Network` / `kuasar-sandbox.network` for the Build execution network, including explicit or automatically resolved Image targets and an empty network object. Network input does not require a Sandbox output; A/B use it for image import and build steps, and Sandbox targets also project it into E.
- At synchronous admission, explicit top-level Sandbox E accepts portable Create configuration, including env, but rejects instance/action-only traffic, nonzero credentials, explicit MMDS routes/secrets and nonempty checkpoint input.
- Only resolved `sandbox,memory:true` applies that latter category. `instance_config_enc` encrypts env/credentials; traffic/checkpoint/MMDS routes remain metadata, and MMDS values use a separate encrypted table. Instance/action fields do not enter portable E/S; portable env retains its own projection rules. Empty objects are not a blanket exemption: `resource:{}` and `traffic:{}` still reject for Image, while empty checkpoint and zero credentials follow their namespace normalization.
- Validate target compatibility as early as it is knowable: explicit targets and bare auto at Register; e2b auto at Trigger after hooks and source alias resolution, if trigger commands or an Image source determine the target. Return HTTP 400 with the conflicting option; a rejected Trigger stays registered and can be corrected without entering the queue.
- If e2b auto still depends on task-local source E command defaults, accept the request. After acceptance, ignore configuration unsupported by the resolved target in preparation, worker publication, result validation and direct IMG reuse. Keep the registered definition unchanged; do not upgrade the target or start Phase C to accommodate options. Target, effective-command and exactly-one-artifact integrity checks still apply. To preserve env, select `sandbox,memory:false`; instance-only inputs require `sandbox,memory:true`.


Build execution resources and final Sandbox resources are independent, without mutual defaults, comparisons or derivation; Trigger `cpuCount`/`memoryMB` only assert immutable Build resources.

Build Register routes serve only its synthetic builder sandbox that might run memory Phase C. Explicit Image/top-level E rejects them during registration; auto is rejected synchronously when known incompatible, otherwise the accepted task omits them if source resolution selects Image. Initial values are encrypted under Build ownership. Terminal transaction removes both routes namespace from builds.metadata_json and the value blob; neither enters final template/snapshot/image. Trigger cannot override MMDS.

Build checkpoint Header/metadata accepts only `merge_ref`/`drop_caches` with true/false/null values. Create-only `max_checkpoints` is rejected with HTTP 400, including null. Build applies `kuasar-sandbox.checkpoint` policy only for resolved sandbox,memory:true and uses it for Phase C capture, never portable config. Known incompatible requests fail synchronously; an accepted source-dependent Image never resolves checkpoint policy or target Sandbox resources.

Build temporary VMs and final template derive from one NetworkSpec: absent hostname uses build-short-ID temporarily and node sandbox hostname in the template, excluding the temporary name. Phase C stores final effective network metadata in its E so Create/restore remains self-describing without Build history. Precedence is current request, then artifact, then node/profile defaults. Image outputs have no Sandbox-metadata channel and cannot recover it from old retained Build rows; SBX/SNP use their E.

### Select Store destinations per Build

Define the named endpoints once in the node's `manifest.yaml`. Keep the existing chunker, encryption and tenant key settings.

```yaml
store:
  endpoint: "read-fallback:unix:///run/store-a.sock,unix:///run/store-b.sock"
  targets:
    a: unix:///run/store-a.sock
    b: unix:///run/store-b.sock
  pool: 4
  timeout: 30s
```

Supply the selection when registering with `POST /v3/templates`. Omit it on the subsequent `POST /v2/templates/{tid}/builds/{bid}`.

```http
X-Kuasar-Sandbox-Builder: {"manifest_config":"a,b","write_policy":"any"}
```

- Use `a`, `b` or `a,b` to select destinations by name. Omitting both fields retains the default endpoint and existing reuse behavior. The node rejects unknown, duplicated or empty names, duplicate endpoints and a policy without a selection. Keep name mappings stable while Builds are pending.
- The default `all` requires every selected destination. `any` requires at least one destination to complete the entire Build publication. Writes run concurrently and wait for the participating operations to finish or time out. Incompatible generation or salt fails admission. A destination that fails any required stage drops out for the rest of that Build.
- A ready status includes `"publishedStores":["b"]` if only B completed the example above. The list follows request order. It is absent for failures and unselected Builds. Retry with a new Build to fill missing copies. Earlier objects remain available for deduplication.
- Existing source images are read through the configured reader and republished to the selected destinations even for a zero-step Build. Workspace and memory graphs must have all required Store dependencies on each reported destination. Retained remote parents are checked in place. Named files remain external. Image Bundle publication (`checkpoint.remote.manifest`) excludes Store selection.
- Template IDs carry no routing information. Configure the optional `read-fallback:` syntax on every node that must read either copy, including the cache origin when using cache-ctl. Ordinary writes use the first endpoint. Two store-ctl processes sharing one data directory provide only one physical copy.

<a id="execution-and-publication"></a>

## Target-aware execution and publication

Builds arrive through e2b APIs ([Build API](#build-api); there is no separate build-submission CLI), enter the builds table and are scheduled by resource pools. Each execution binds one sandbox-builder@<run-id> unit. Image pulls and build steps execute inside microVMs. Host run-builder relays artifact streams, fetches/decompresses COPY contexts and publishes outputs; therefore the boundary is guest execution of tenant build commands, not absence of tenant bytes from host userspace.

Register-time builder.target names three outputs: `{kind:"image"}`, `{kind:"sandbox",memory:false}` and `{kind:"sandbox",memory:true}`. The first two skip C; top-level Sandbox E is assembled from final image plus ordinary Create config without a VM. Only memory Sandbox cold-starts C and captures a Snapshot. When run-builder reads the source E, an inherited workspace requires the Sandbox target specified at registration. A build with workspaces and an omitted target fails. For automatic target selection without workspaces, apply the [profile and command rules](#request-scoped-builder-input).

Every source first becomes an image or cold Sandbox E, then A/B yields this Build's top-level image. Builds never restore source S memory/VMM state: S only locates E. RUN and COPY produce a flattened root image. The final Sandbox target retains the initial contents of its declared disks, including inherited data disks. Phase B writes to those disks stay in its private writers. When deriving a Sandbox from E, paths for newly declared empty slots use temporary filesystems in B. RUN and COPY can write at these paths, and the flattened root image excludes their contents. The published slot stays unbound. A memory result pairs its new S with this Build’s E.

A/B/C sandboxes use single-layer writable disks (raw, or v1 when encrypted),
without `--enable-checkpoint`. Builds do not use business pause/resume, so their
import, build steps and final template preparation avoid the versioned backend's
index and copy-on-write costs. The stage PathID remains `a`, `b` or `c`,
independently of the phase SandboxID. The final template snapshot can still
capture memory: it writes ordinary copied artifacts under
`<BuildBaseDir>/checkpoint` without `--checkpoint`. The `checkpoint.mode`
setting selects local/bundle artifact packaging, not the writable disk backend.
The published template is independent of stage disks and can later start a
managed business sandbox with Checkpoint enabled. The existing Build finalizer
cleans owned directories after execution ownership has ended.

Source preparation preserves a Checkpoint E layout through Open, Clone and
Validate, including when S selects that E. Its fixed disk contents are materialized into independent Build storage before
use, even though the Build runtime disables Checkpoint; they are not replaced
by a blank template. Root-only E and E carrying a [workspace](sandbox-lifecycle.md#workspace-storage) can serve as build sources. The builder publishes the complete native E with the initial contents of its data disks. An unused slot retains its geometry and mounts. Startup preparation, first-access cost and ordinary
template copying remain separate from the named local-Pause benefit described
in [node capture](sandbox-lifecycle.md#local-disk-checkpoints).

**Conductor, once per Build:** registered/waiting creates no object directories. A durable execution claim precedes BuildRunDir=`<RunRoot>/builds/<BuildID>` and BuildBaseDir=`<BaseRoot>/builds/<BuildID>`, including checkpoint. Parse request-only spec/resource policy, allocate from builder pool, then durably bind exact run ID, starting a unit on demand if no idle one exists. Run-builder retrieves bootstrap. For SBX/SNP fromTemplate, task reads root config under cold/E-selection semantics and submits a summary; image fast path needs no second RPC. Strictly parse inherited network and merge current request; allocate one slot through TAPFD/1 PREPARE when tapfd_socket is configured, otherwise connector-ctl vswitch attach. All phases sequentially reuse that slot/tapfd. Mint envd token, then atomically write port/token and nonsecret runtime_prepare_json in one exact-run SQLite CAS. Runtime preparation schema v5 freezes the accepted root S/E pair together with the digest and source command presence for equivalent recovery; replay compares the pair as well as the digest, including after restart; only an actual Sandbox target resolves Sandbox resources, and only memory=true resolves checkpoint/instance policy. Preparation records the complete root pair and digest, resolved build/template network and independent A/B execution versus target Sandbox resources. For e2b+MMDS where the resolved target is memory Sandbox, publish a synthetic Sandbox route before handing off final BuildSpec: C may start immediately and needs floating-IP self-resolution. This route projects registration MMDS routes and initial build-owner values to the builder guest. Run-builder executes the pipeline and reports `{target, exactly-one-of image_ref|sandbox_ref|snapshot_ref, start_cmd,ready_cmd,error,failure_stage}` through config-socket. While retaining execution claim, conductor first durably stores and fail-closed validates the result against requested/auto target. Terminal derived kind is img/sbx/snp; names/aliases store `<profile>-<kind>-<base64url(portable-ref)>`. Nonterminal Build.Kind stays empty and is never a second target authority. Profile is explicit throughout registration→BuildSpec; checkpoint.mode travels as checkpoint_mode to C. Register/trigger validate request network metadata before enqueueing; strict inherited artifact metadata validation follows task summary and can fail asynchronously during preparation. Resolve network once, supplementing profile/node defaults: the same NetworkSpec derives host AttachReq and guest BuildNet. Transit fields affect host Attach only and remain absent from BuildNet; without transit they stay zero.

Node config first validates publication matrix, especially that checkpoint.remote.manifest=true requires an absolute ref_location_parent. Before scanning any source image, writing large directory files or starting a VM, run-builder loads manifest_config, pins the task customer key and obtains/verifies image Bundle write admission. SBX/SNP two-stage bootstrap performs the same preflight before task-local E/S readers open the root carrier. Failure yields Build error without starting a phase or returning an artifact ref.

Synthetic MMDS routes publish only after durable real builder RunID, which also fences MMDSv2 token incarnation. Pipeline completion first withdraws the route view. Every ready/error/cleanup terminal update atomically removes MMDS route namespace and encrypted values with the Build row update. Registration MMDS input is request-scoped: it enters neither final template metadata, snapshot.cfg, images nor later Sandboxes; Trigger cannot rewrite it.

**Inside run-builder ([`node-ctl run-sandbox` / `run-builder`](node.md#task-launcher-commands)):** BuildSpec ([Task handoff](#task-handoff)) drives at most three phases, each one microVM launched as a direct sandbox-ctl child. Per-phase anonymous pipes pass `--ready-fd=<actual child fd>` through ExtraFiles. Parent strictly waits for `control_ready\nready\nEOF` and closes its writer immediately after successful Start; early child exit becomes EOF. A waits only for this runtime wire with a 60-second deadline, without guest-exec polling. B and e2b C additionally wait for envd /health within their per-boot 90-second deadline, shared with runtime readiness. Bare C waits for runtime readiness under that deadline, then uses the fixed 20-second readiness wait without envd.

`BuildSpec.runtime_timeouts` carries the current node
`sandbox.timeouts.app_start` policy into every actual A/B/C phase, including B
launched from source E. This bounds initial runtime app startup after
`launch_ack`, not the tenant `startCmd`/`readyCmd` or a RUN step. An empty or zero
value adds no startup deadline; it does not remove the phase readiness waits or
absolute Build deadline. Positive values add a bound without changing socket
deadlines. Configure the node policy separately from
`builder.{pull,step,ready,total}_timeout_sec`; source E does not supply it.

The shared child-start boundary only injects the trusted VMM/readiness descriptors, derives their child FD numbers and starts the command. It closes the parent readiness copy on either success or failure, borrows the VMM descriptor, and leaves exactly one Wait to the caller. Command construction, environment, stage cancellation, readiness consumption and phase teardown remain Build responsibilities; sharing the spawn boundary does not change the Build lifecycle.

Each phase keeps its globally unique logical SandboxID but has PathID a, b or c. Run-builder invokes `sandbox-ctl run --run-root <BuildRunDir> --base-root <BuildBaseDir> --path-id <a|b|c> --sandbox-id <logical-phase-sid>`. Phase YAML, envd/ctl sockets and small JSON live in BuildRunDir/<phase>; writable diffs live in BuildBaseDir/<phase> with logical SandboxID retained in filenames. Phase exec/snapshot locates ctl.sock only by PathID. A sandboxer exit removes only its own RunDir, preserving BuildRunDir and siblings. Final node-local Build cleanup removes both complete Build directories.

- **A import (fromImage):** an empty single-disk Sandbox uses writable ext4 initialized from builder.diff_template as root, with no base image and launch.placeholder as anchor. The shared guest runtime supplies flatten-ctl under /opt/sandbox-runtime. With builder.referer.enabled, guest first runs `flatten-ctl referer lookup --json --owner <owner> <fromImage>` using tenant registry credentials. Lookup accepts only valid, unexpired referrers. On a hit, host validates the returned manifest ID and directly selects manifest://<id>, skipping pull/flatten. Unsupported/error follows fallback policy. On miss, guest `flatten-ctl export --output - <subject digest>` pulls/flattens the exact immutable identity shared by lookup, export and writeback; exec stdio relays the tarstream artifact to BuildBaseDir/checkpoint/image.img. If lookup confirmed Referrers support and writeback=true, host publishes via sandboxer and guest runs `flatten-ctl referer put --owner <owner> --manifest-id <id> <subject>` only when final image policy already requires that IMG in Manifest Store. Skip writeback when top-level E is the sole image-class root or remote.manifest=true; never create an intermediate IMG Manifest solely for a referrer. MANIFEST_KEY remains host-side for owner tokens/publication and never enters guest referer commands.
  Lookup, export and writeback require the same generator conversion policy through `--conversion-semantics`. The host also checks the policy reported by lookup before accepting a hit. The policy is `umoci-go-erofs-no-xattr-v1`: complete OCI layer verification/application and Go-generated EROFS without xattrs, including file capabilities and security labels. Referrers with absent or different conversion policy are conversion misses; owner, expiry, platform and tenant authorization checks still apply. A guest runtime lacking the required policy fails explicitly, including when lookup fallback is enabled. Original layer-cache entries and explicitly selected older artifacts remain usable. The conversion policy is separate from the internal Plan schema and artifact content identity.

- **B build/materialize (steps or source E):** image sources use their local/Manifest base image, builder runtime and a large writable upper from the same diff_template. SBX/SNP cold-run `sandbox-ctl run --from <E>` with E's complete root graph. An existing active ext4 base gets a fresh empty COW layer without a template, preserving its data and capacity; only an empty upper selects builder.diff_template. The EROFS lower is a separate device and does not block creation of its empty ext4 upper. B retains source disk mounts and uses its own workload, files and init configuration. The final target inherits source defaults through the shared cold configuration. Envd is the app in tool posture: always -isnotfc, no /init/token, with its only /run/e2b disk footprint on excluded tmpfs. Execute RUN steps sequentially through envd process.Start using `/bin/bash -l -c <cmd>`, operation-user Basic authorization and Connect-Timeout-Ms for each step budget; guest also kills on expiry. Host accumulates ENV/WORKDIR/USER starting from base image config, so RUN sees Docker-style context. ARG only substitutes `${k}` and never enters the image. Bash is thus an image contract for steps/startCmd, as in e2b. After steps, host overlays accumulated context on base config and writes it into guest. `flatten-ctl mountpoint /.kuasar-build` creates a self-bind mount, then `export --skip-mounts --runtime-config … --tmpdir /.kuasar-build --output - /` streams a new image back. The export mount and /opt/sandbox-runtime are excluded mounts, avoiding self-inclusion/toolchain leakage. E always runs B even without steps, producing a complete top-level image independent of source E/root layers.
  RUN steps must finish writing the selected rootfs before returning. The build contract requires that tree to remain stable until export completes; selection and content checks detect changes but do not provide an atomic snapshot or enforce termination of background processes.

- **C memory snapshot (only resolved sandbox,memory=true):** use the same cold-config projection as ordinary Create/top-level E and fully replace boot with the final image. Image sources cold-run normally. With E defaults, use `sandbox-ctl run --from <E> --replace-boot --config <C0>`, never --restore S. Production e2b envd posture follows deployment ([MMDS](node-proxy.md#mmds)); /init supplies registration envVars and optional instance credentials, with subsequent RPCs carrying X-Access-Token. Optional startCmd runs through envd as default user in /home/user. Retain its stream until ready, then disconnect; envd does not kill on stream loss, so the process freezes into the snapshot as envd-managed. Poll readyCmd every two seconds within ready_timeout_sec. Without readyCmd, wait a fixed 20 seconds regardless of startCmd, subject to absolute Build deadline/cancellation. Omitting startCmd is also valid in C. Close its stream first, failing if the command already failed, then run `sandbox-ctl snapshot --json --path-id c --output <BuildBaseDir>/checkpoint --mode <local|bundle> --run-root <BuildRunDir>`. The path ID `c` selects the stage directory for this Build. Its logical SandboxID is `bp-c-…`. Publication uses the actual reference returned in the JSON result.

**Two guest channels:** e2b semantic commands—steps/startCmd/readyCmd—use envd, matching its build operations. Platform mechanisms—flatten pull/export, runtime-config injection and artifact relay—use sandbox-ctl exec with raw stdio, available on arbitrary rootfs without image userland dependencies.

**FromTemplate:** sources are canonical artifacts. IMG is already an image carrier and can be reused without steps; steps require B. SBX opens E task-locally. SNP opens only S root config to find sandbox_ref, then follows the identical E path. No phase receives S, reads/prefetches memory payload, includes memory from-refs in closure or runs --restore. Complete PortableSandboxConfig remains inside run-builder for B materialization and Sandbox target's non-boot defaults. A source with Workspace projections supplies the complete native disk table, including ordinary disks. Build accepts inherited frozen disks and declarations of empty slots. New disk media, default-from-slot selection and new binding are rejected at registration, trigger and worker admission.

FromTemplate and fromImage are mutually exclusive. All E/S sources run B even without steps, so only an IMG without steps permits zero-VM reuse. E metadata's e2b.start_cmd/e2b.ready_cmd supplies e2b-profile defaults, overridden by nonempty Trigger commands. Explicit Image clears inherited commands without execution, and explicit Image plus Trigger commands is synchronously rejected. Strict network inheritance before host Attach is current explicit Build NetworkSpec > source E NetworkSpec > current profile/node defaults. IMG has no artifact-metadata channel and never recovers defaults from retention-bounded Build rows.

Task-local ref-location mapping retains only selected E and root refs required for B cold launch, filtering S memory-only Bundle locations and source S. B exports a complete top-level image. Final E assembly combines this image with the target’s initial disk table. For a memory target with Workspaces, C cold-boots a private E whose root lower is the published IMG and whose root upper is initialized from the configured ext4 template. This E carries the target disk table and binding records. If C's final image publishes as a located Bundle, pass its actual publication name→directory mapping in C argv and retain all mappings still referenced by checkpoint graph during publication.

**COPY/ADD (context uploaded directly to object storage):** COPY extracts a tar into rootfs, a filesystem mechanism rather than an e2b process operation. It therefore uses sandbox-ctl exec + flatten-ctl, without envd or image-provided tar/gzip. Flatten's pure-Go extraction supports scratch/distroless. Three stages:

1. **Upload negotiation ([Build API](#build-api) files endpoint):** the client sends `GET /templates/{tid}/files/{hash}` to the Node that owns the Build. The [cluster Router](cluster.md#client-access) does not expose this upload-negotiation endpoint. After ownership validation, server returns {present,url}; if absent, client directly PUTs gzip(tar) to the presigned bucket URL, with no upload bytes through control. Object keys use `{prefix}/files/{aaaa}/{bb}/{id}/{hash}`. Strip `transient-` from the registration ID to obtain `id`; the two shards are `id[0:4]` and `id[4:6]`. Standalone registration generates UUIDv7 IDs. The cluster Router normally generates random hexadecimal IDs. Use actual object age or an explicit retention policy for cleanup. Endpoint ownership limits signed URLs to the caller's tid path; bucket stays private and clients receive no storage credentials.
2. **Trigger validation:** HeadObject checks each COPY (tid,hash). Missing files_storage returns 501; missing upload returns 400 before execution.
3. **Build extraction:** BuildSpecFor presigns each GET for total+5m. Host run-builder fetches and gunzips the context, then calls `sandbox-ctl exec --stdin-from <tar> -- flatten-ctl tar extract --dense [--chown O][--chmod M] <rule>`. Derive rules from src/dst and context entries: whole-root `:dst/`, directory-prefix `src/:dst/`, single-file `src:out`. Relative dst resolves under accumulated WORKDIR, default /. Default owner is Docker-style 0:0, overridden by --chown; names resolve using extraction-root /etc/passwd. Dense preserves the sparse rule: without authoritative hole metadata, zeros are data. COPY accepts one source, matching e2b executor's limit.

**Object storage (builder.files_storage, [Build configuration](#build-configuration)):** S3/OBS. Conductor only presigns and HEADs, the AWS SDK integration point. Local deployments can use versitygw built with `make -C guest-runtime/native-deps versitygw`. Force_path_style defaults false for virtual-host addressing; use true for versitygw/minio.

**Publication and target matrix:**

Create the publication plan once after resolving target; never infer it from a worker result field. Image class comprises final IMG, top-level disk-only E and C's immutable IMG. Checkpoint class comprises C's incremental E, S and memory/disk incremental layers. Both E forms are standard Sandbox E, but only top-level E contains complete EROFS payload and uses image policy.

| Configuration | Image target | Sandbox, memory=false | Sandbox, memory=true |
|---|---|---|---|
| Empty parent, manifest=false | IMG → Manifest Store | Top-level E → Manifest Store | IMG, EΔ, S → Manifest Store |
| Nonempty parent, manifest=false | IMG → Manifest Store | Top-level E → Manifest Store | IMG → Manifest Store; EΔ/S → named location |
| Nonempty parent, manifest=true | IMG Bundle → named location | Top-level E Bundle → named location | IMG Bundle → named location; EΔ/S → named location |
| Empty parent, manifest=true | Invalid configuration | Invalid configuration | Invalid configuration |

Checkpoint.remote.manifest=true means directly materializing manifest-backed image-class logical artifacts as single-root Manifest Bundles in the named location, rather than uploading them to Manifest Store. Checkpoint.mode=local|bundle selects tarstream or Manifest Bundle only for new checkpoint-class payloads. Copies and reference-only changes inherit actual carriers, independently for E/S. Builder forwards mode to publish, where the artifact layer decides whether it applies. Image class always uses Bundle in this named mode. With manifest=false, ref_location_parent does not change Image/top-level-E's Manifest Store destination.

- **Image:** send current logical source directly to sandboxer's typed publisher. Manifest=false returns manifest://IMG and may preserve the identity fast path for an existing IMG without steps. Manifest=true always uses Bundle publisher, including existing manifest/located Bundle sources, with common validation/content-address reuse, returning only located image_ref.
- **Sandbox, memory=false:** directly open final image—digest-qualified `file://<BuildBaseDir>/checkpoint/image.img@digest:...`, manifest:// or located image Bundle—materialize image defaults/canonical portable runtime config and assemble a standard direct-EROFS self-layout Sandbox E logical source. Publish it directly through Manifest/Bundle API, without separate IMG publication, manifest-ctl store, fetching a local IMG back through Manifest or staging a complete .sandbox under RunDir/BaseDir. Skip C and start/ready; return only sandbox_ref.
- **Sandbox, memory=true:** publish final IMG under image policy and use its portable ref as C replacement boot. Pass the actual located IMG mapping to Phase C, including when it inherits its initial disk table from the private E. After C cold run, capture EΔ/S and publish under checkpoint policy, returning only snapshot_ref. EΔ retains that IMG ref. Neither local tarstream nor Snapshot Bundle rematerializes/copies portable image Bundle. There is no source-memory restoration or disk-only C branch.

Each named publication derives its name from the bare BuildID, so every publication of one build converges on one directory; each ref carries its own name. Single-root image Bundles create no .image/.sandbox tarstream or semantic BuildID/SandboxID alias; they commit only `<manifest-root>.bundle`. Publication uses target-directory temporary files, root-last finalization, complete validation, exclusive final creation, checked full writes/Close and reopening/validating the final path. The publisher intentionally does not fsync the fresh final or parent directory: success is logical publication, without a power-loss durability guarantee ([implementation](https://github.com/kuasar-sandbox/sandboxer/blob/main/pkg/artifact/location_target.go)). Concurrent/retried publication reuses only strictly verified same-key regular finals; corrupt, symlinked or mismatched finals fail closed. Failure returns no terminal ref; existing Build finalizer still removes complete RunDir/BaseDir.

Top-level E and C's initial C0 use one BuildColdConfig projection: source E non-boot defaults < registration Create options < builder-managed start/ready. Resources/network/boot/launch/env/mounts/files/init/metadata have identical semantics. Effective start/ready and NetworkSpec enter E metadata, preserving a self-describing canonical TemplateID after Build-row TTL. Omitted hostname records the ordinary Sandbox default, never build-<id>.

**Build logs (journald → status API → SDK on_build_logs):** SDK reads the `build` stream on demand, excluding `console` and `sandbox-ctl` component diagnostics. Complete phase targets carry `KUASAR_BUILD_ID`/`KUASAR_RUN_ID`; target construction and independent output identities are owned by [Build journal identities](observability.md#journal-build-output). Run-builder writes milestones—import: pulling…, step N: RUN…, template: ready, uploading…—through pure-Go `go-systemd/journal` and replays retained RUN/startCmd envd streams into that sink, since envd itself has no journal. Phase app stdout/stderr and the four journal-routed flatten/export/referrer exec call sites use complete `build` targets. Flatten omits `--no-progress`, retaining layer counts and flatten progress. File/artifact destinations and stderr error-tail capture remain independent. Pipeline failure appends `build failed: <err>`. There are no temporary log files; sending/storage remain best-effort and disabling unit rate limiting does not guarantee delivery. Status paginates by ?logsOffset count ([Build API](#build-api)): conductor runs `journalctl KUASAR_BUILD_ID=<bid> SYSLOG_IDENTIFIER=build --output=json`, reads MESSAGE/PRIORITY/timestamp, maps ≤3 to error, 4 warn, ≥7 debug and others info, and returns the [offset:] slice as logs[] and logEntries[{timestamp,level,message}]. Reading is best-effort: non-systemd/missing logs yields an empty list without blocking status. Journalctl avoids CGO-dependent sdjournal; writes use pure Go. Pipeline failure returns generic reason.message `build failed; see build logs`, with detail in the stream. Infrastructure failure before pipeline/result has no pipeline logs and reports the host error directly. Disabling unit rate limiting does not guarantee log delivery across every journal failure.

**FromImage selection:** Trigger can explicitly supply it. In the e2b CLI workflow that locally docker-builds/pushes and omits a trigger image, builder.image_uri_mask replaces `{templateID}` and `{buildID}` in the complete configured string, for example `registry/repo/{templateID}:{buildID}`, without appending a path and must match CLI E2B_IMAGE_URI_MASK. Guest must reach this registry: local registries bind a non-loopback address reachable through vswitch management VIP; external registries use NAT. Missing both sources rejects Trigger. For local/private registries, configure builder.insecure_registry and builder.platform.

**Registry TLS (HTTPS with internal/self-signed CA):** --insecure selects an HTTP-capable URL scheme; it does not disable TLS certificate validation. HTTPS internal CAs use flatten TLS configuration. This is per-Build trust policy supplied at registration through X-Kuasar-Sandbox-Builder, builder.registry.tls, outside Node configuration:

- Either ca_bundle_pem, at most 16 KiB of inline PEM containing parseable X.509 CERTIFICATE blocks, or insecure_skip_verify=true; mutually exclusive, with empty tls rejected.
- Register-only; Trigger with builder.registry returns 400.
- Only fromImage; fromTemplate plus registry.tls is rejected.
- Mutually exclusive with node insecure_registry's plain HTTP for the same Build.
- Builder projects PEM and generated flatten YAML into Phase A read-only files /run/kuasar-build/flatten/registry-ca.pem and config.yaml, mode 0444+read_only on /run tmpfs, outside the Build root disk. Import export/referer lookup/referer put all receive --config. Flatten appends the CA to system roots rather than replacing them. This policy never enters final metadata or other Builds.

**Two-level admission:** in one SQLite transaction, Register checks count/CPU/memory/storage against builder.admission.registration and inserts/charges the immutable definition. Trigger only moves registered→waiting. Scheduler uses stable `waiting_sequence` FIFO (durable successful Trigger commit order) and transactionally claims builder.admission.execution. Insufficient capacity stays waiting until queue_ttl makes it durably terminal. After claiming, durably bind the exact builder run ID, then publish assignment. Execution CPU/memory remain aggregate admission limits; storage is admission-only in V1. Builder status/metrics expose configured/durable usage, headroom, queues and rejection/expiry counters. Legacy max_concurrent/cpu_quota/memory_max/vcpu/memory settings are rejected. Both atomic admission writes also reject aggregate int64 overflow in unlimited dimensions; this preserves ledger arithmetic without adding a configured resource limit.

Each actual A/B/C phase has its own SID and uses ordinary sandbox-ctl controller Admit/heartbeat/Release, fully tearing down/releasing before the next phase. A/B resources derive only from immutable Build.Resources. Registration Create resources instead use E portable capacity defaults where present for final E/C0; Image has exact-zero target resources and need not resolve them. Neither derives from the other. Global Build admission remains separate from resource-pool scheduling and runtime reservations. The prospective scheduling claim takes the per-dimension maximum of resolved A/B capacity and, for memory targets, C capacity; each actual phase replaces that claim with its own Capacity rather than adding a second charge. Disk-only E has no C reservation.

Ready/error are retained Build history. Registration usage ends at cancel/delete intent commit or normal terminal transition. Terminal commit records finished_unix. An executed Build first completes unit/cgroup/network/runtime/result/directory cleanup, then terminal commit releases its execution claim. Fully cleaned, unclaimed rows can be explicitly deleted immediately or reaped after terminal_ttl. Status, transient registration TemplateID, names/aliases and local listing disappear with the row; previously returned canonical TemplateIDs still work for Create/fromTemplate.

**Image-pull credentials, in priority order, otherwise anonymous:**

1. Task pull token: SDK api_headers X-Kuasar-Pull-Token contains kpt_, sealed by e2b-key-ctl seal-pull-token using a tenant-manifest-key derivative; conductor unseals with the installed tenant key.
2. SDK plaintext: Trigger fromImageRegistry{username,password}.
3. Tenant defaults: manifest_keys.registry_auth_enc stores docker config.json bound to the complete pair. Manifest-key add --registry-auth or username/password/token flags can assemble a catch-all `*`; resolve by image host, then `*`.

Encrypt selected credentials into builds.registry_auth_enc. During Build, decrypt into FLATTEN_REGISTRY_{USERNAME,PASSWORD|TOKEN}; flatten pkg/remote prefers token. Exec environment carries only FLATTEN_* into import guest. MANIFEST_KEY and KUASAR_SECRET_PLUGINS remain in the host task environment. Tenant root specifications and pull credentials are encrypted in SQLite, then decrypted for authorized runtime use. The authenticated task receives the original MANIFEST_KEY text, which can be hex or a Secret plugin reference; a reference is resolved only at its host-side usage boundary. Selected FLATTEN_* values enter guest exec environments. Environment delivery is not encryption. These platform credentials are absent from generated phase YAML; caller-supplied workload env/files can themselves contain sensitive values and are a separate input category.

**Unsupported:** multi-source COPY (e2b executor likewise uses one src/dst), step caching (force is accepted but ignored; steps execute fully) and server-side Dockerfile parsing (CLI expands it into steps).

<a id="task-handoff"></a>

## Task handoff

Deploy matching versions of Conductor and every active or prewarmed `run-builder`. The current BuildTask schema is v9. Bootstrap and prepare completion both require the exact version. Drain active work before the upgrade and replace idle builders before admitting new Builds. The schema covers systemd policy, the product envd environment and aggregate/per-disk diffstore QoS for Build execution and target resources.

Use the authenticated [node config socket and run plane](node.md#local-control-channels). Peer PID, exact RunID and locked task pidfile are verified before secret-bearing providers. The shared plane owns assignment and phase/result report envelopes; the Build-specific payload follows.

- **run-builder:** lock `<BuildRunDir>/builder.pid` after assignment and request exact-BuildID/RunID bootstrap. fromImage and IMG fromTemplate return final BuildSpec in that RPC. SBX/SNP fromTemplate installs authoritative `MANIFEST_KEY` and performs cold/E-selection preparation in the task. SNP uses S only to locate E. Complete E/source-image config and filtered sorted ref-locations remain in the task; only a bounded non-secret summary goes to conductor before final BuildSpec. Readers/fetchers are explicitly closed before submission; conductor reads no tenant artifacts. run-builder merges retained local results into final spec and **remains resident** to drive the target-aware pipeline of at most three phases ([Target-aware execution and publication](#execution-and-publication)). Each `sandbox-ctl run` is its direct child; the entire Build is charged to the unit cgroup. It returns `{target, exactly-one-of image_ref|sandbox_ref|snapshot_ref, start_cmd, ready_cmd, error, failure_stage}` over config-socket. Root-config reads, preparation RPCs, phase reports and pipeline share one absolute deadline, reserving at most the final five seconds for durable result reporting. With less than ten seconds left, half the remaining budget is reserved, preventing a short timeout from expiring before work starts without resetting/extending the total budget. Only the final result POST may use that tail window. BuildID remains durable business identity and the verbatim directory leaf; the 48-byte cap keeps the deepest phase UDS within supported RunRoot/Linux `sun_path` limits.

- `POST /internal/task/build/bootstrap` takes `{build_id, run_id, version}`. Both bootstrap and `POST /internal/task/build/prepare` reject a BuildTask version mismatch with HTTP 400 before reading secret-bearing providers. The artifact preparation payload uses an independent v5 schema. It binds the exact root S/E pair to the RunID and resolution digest. The optional Build-only command-presence summary reports whether commands exist without returning their text. See [BuildTask](../internal/configsock/build_task.go), [ArtifactPrepare](../internal/configsock/sandbox_task.go) and [QoS upgrade and rollback](node-resource.md#diff-cow-qos).

  Authenticated Build bootstrap returns task environment and exactly one Final/Prepare. Final BuildSpec includes build_id/profile/run_dir/base_dir, from_image or from_template plus kind, requested_target, checkpoint_mode, steps/start_cmd/ready_cmd, paths/net, Build resources, final Sandbox resources/spec/namespaces/environment, mmds_enabled/envd_token, insecure/platform, runtime_timeouts and Build timeouts. Task environment contains MANIFEST_KEY, the trusted node's KUASAR_SECRET_PLUGINS configuration, and tenant FLATTEN_* pull credentials. Artifact Prepare includes RunID, source kind/ref, its accepted E when recovering a prepared Snapshot, LaunchMode, manifest config, ref-location parent, ref limits and absolute deadline from execution claim. Task reads root config and POSTs build_id/run_id/version/summary to /internal/task/build/prepare. Equal pair and digest return the same final result; conflict returns 409; waiter cancellation does not revoke accepted summary.

  Paths contain host kernel/runtime, two diff templates, sandbox-ctl, host flatten-ctl for referrer-hit validation only, and manifest config. Net contains the conductor-attached slot: TAPFD transport, MAC, inner IP, nexthop, hostname and DNS, reused throughout sequential phases. SBX reads E directly. SNP reads S's sandbox_ref to locate E and excludes S memory/from-refs. The bounded summary includes the exact root S/E pair; full E config and the selected runtime argv ref stay in run-builder, which must materialize Phase B. Final work is available only while that assigned Build unit is alive; its exit invalidates pending ownership.

<a id="builder-unit-and-process-lifecycle"></a>

### Builder unit and process lifecycle

Unit installation, shared pool assignment and cgroup infrastructure remain in [Process management through systemd template units](node.md#systemd-pools); journal targets, identity and send limits belong to [Journal output](observability.md#logs).

**Builder unit** (`%i` is RunID):

```ini
# sandbox-builder@.service (Generated)
[Unit]
Description=kuasar image build runner %i
CollectMode=inactive-or-failed

[Service]
Type=exec
WorkingDirectory=/run/sandbox
StandardError=journal
# Disable unit rate limiting for Build detail; journal failures can still lose logs (Journald and log labels)
LogRateLimitIntervalSec=0
ExecStart=<node-ctl> run-builder --pidfile=/run/sandbox/runners/%i.pid \
          --config-socket=/run/sandbox/node-ctl.socket --run-id=%i
ExecStopPost=/bin/rm -f /run/sandbox/runners/%i.pid
KillMode=control-group
Slice=sandbox-builder.slice
# Phase ctl/vmm subgroups and trusted VMM cgroup FD
Delegate=yes
```

Builder locks `<BuildRunDir>/builder.pid`, obtains exact-run bootstrap and, for artifacts, prepares the root before final BuildSpec; images receive final spec directly. It remains resident for the target-aware pipeline of up to three phases. Phase sandbox-ctl/CH processes are its descendants, charged to the entire builder unit. Results return through config-socket. KillMode=control-group makes StopUnit/timeouts cover phase VMs as well; normal systemd termination starts with SIGTERM and uses SIGKILL after the stop timeout if processes remain.

After global execution admission, Builder placement uses resource capacity,
operation permission, supply and runtime utilization, then runner priority with
random ties. `size` remains an idle target. Artifact preparation can replace its
worker before final launch, once authoritative capacity is known. All actual
phases of one Build use the same Builder,
never ordinary runner pools. Global registration/execution ledgers, FIFO claims
and cleanup/release order stay unchanged. Only installation/enumeration deduplicate
shared templates; pools remain independent.

The resource-pool scheduling claim initially covers the largest prospective serial
phase. Each actual phase replaces it with that phase's Capacity in the same
resource pool. Phase completion is durable and the old VM/runtime reservation is
fenced before the next phase can begin; a prelaunch claim is not an extra Builder
business quota or an outer cgroup limit. A preparation-only worker starts no VM.
If preparation requires another pool, stop that worker before clearing assignment,
prepare on its replacement and verify matching summaries before final launch.

RunID ownership is registered before StartUnit; actual unit ownership survives
assignment until lifecycle cleanup. Restart restores actual units from configured
templates, retaining the durable-binding-first WaitAssignment retry path. Cancel,
terminal deletion, failure, accepted-result and pending-cleanup paths use the actual
unit; enumeration failure cannot clear ownership. Keep templates with execution or
pending cleanup in configuration. Old unassigned workers are cleaned as orphans;
new pools independently replenish their idle targets.

Builder services and sandbox-builder.slice provide process ownership, delegation and group reclamation. Generated units/slices do not derive outer CPUQuota/MemoryMax/MemoryHigh or weight enforcement from Builder business quotas. Explicit [resource-pool placement drop-ins](node-resource.md#pool-systemd-placement) are installed separately. A nonzero builder_pool_size is independent of finite execution admission limits; idle units have no Build claim. Both idle and on-demand workers receive assignment only after a durable execution claim and successful exact run-ID binding. A failed binding publishes no assignment; the unassigned worker and Build retain the existing pool and ownership cleanup rules.

Build.Resources remains immutable and supplies both admission/accounting and resolveBuildExecutionResources for A/B Sandboxes. resolveBuildTargetResources independently resolves the final Sandbox. sandbox-ctl owns actual VMM memory.max, memory.high, CPU capacity ceiling and weight; ctl remains isolated in its sibling cgroup. Recovery checks execution identity, liveness, durable preparation, accepted result, deadline, phase and cleanup ownership, without reading service/slice resource properties.

<a id="upgrading-an-existing-deployment"></a>

#### Upgrading an existing deployment

The removed outer systemd enforcement contract is not replaced by a parent quota, weight, memory.high, overhead budget or background cleaner. New unit instances receive no automatically derived Builder business-quota properties; explicitly configured resource-pool drop-ins still apply. Updating a project-generated sandbox-builder.slice removes its CPUQuota/MemoryMax lines and reloads systemd. Existing live services can still retain runtime properties installed by the old process; daemon-reload alone does not remove their source files.

For a one-time deployment upgrade:

1. Arrange a maintenance window, pause new Build submissions, and let existing Builds finish through their normal lifecycle. Verify exact Build status, execution claims and runtime/phase ownership; do not terminate live Builds or release unfinished claims for this cleanup. Keep a consistent database/config backup before upgrading writers. If upgrading with live Builds, leave their old runtime settings alone until they finish; recovery no longer rejects them based on those values.
2. With `units.install=true`, the new conductor updates its project-generated slice file. With `units.install=false`, operators update their own files. Inspect `FragmentPath`, `DropInPaths` and file contents first; remove only old project-generated CPUQuota/MemoryMax directives whose source is confirmed. Preserve operator drop-ins and unrelated unit properties.
3. Inspect each completed old run by exact unit name. Old `SetResources` used runtime-only D-Bus properties, normally backed by the two files below. Verify their provenance and that the Build/unit has no remaining execution or cleanup owner before removing either. A missing or differently named file requires inspection, not a wildcard or `systemctl revert`. Do not apply these commands to a template, all instances or an ancestor slice.

```bash
unit='sandbox-builder@<completed-run-id>.service'
systemctl show "$unit" -p ActiveState -p SubState -p ControlGroup -p FragmentPath -p DropInPaths
systemctl cat "$unit"
# Only after exact ownership and source confirmation:
rm -- "/run/systemd/system.control/$unit.d/50-CPUQuota.conf" \
      "/run/systemd/system.control/$unit.d/50-MemoryMax.conf"
systemctl daemon-reload
```

4. Inspect actual cgroup values for the updated slice and a fresh execution, using `systemctl show --value -p ControlGroup <exact-unit>` to locate them. In an isolated deployment without operator policy, parent service/slice `cpu.max` starts with `max`, `memory.max=max`, and ctl remains outside VMM limits. Keep VMM `memory.max`, `memory.high`, capacity ceiling and weight under sandbox-ctl's existing policy. A completed service may already have no cgroup; its absence is not evidence about a later instance. Resolve any retained setting by its confirmed source, without overwriting operator policy or changing arbitrary ancestor slices.

`Store.Open` independently drops only `builds.enforcement_status` when present in a supported schema. It preserves business rows, credentials, accepted results, claims and ownership, and fails startup on migration error. Development databases missing `builds.instance_config_enc` require a rebuild. The new schema/API/BuildView contain no systemd enforcement field; `storageEnforcement: admission-only` retains its separate meaning. Old writers still reference the removed column and are not a supported mixed-version or direct rollback path; coordinate writer versions and any rollback with the consistent pre-upgrade backup.

<a id="recovery"></a>

## Persistence, recovery and retention

Build uses the same node SQLite database; its complete dedicated tables are:

```text
builds         build_id PK, template_id(transient-…), persist_id(<profile>-<kind>-<base64url-ref>),
               api_secret_hash, api_secret_enc, manifest_key_hash, manifest_key_enc,
               profile, kind, from_image, from_template, start_cmd, ready_cmd, steps_json,
               status(registered|waiting|building|ready|error), reason, run_id,
               names_json, aliases_json, registry_auth_enc,
               registration_image_repo, registration_registry_auth_enc,
               registration_mmds_routes_digest, registration_mmds_values_digest,
               registration_request_digest, cluster_group,
               resources_cpu(milli-CPU), resources_memory(bytes), resources_storage(bytes),
               metadata_json, builder_json, instance_config_enc,
               waiting_unix, waiting_sequence, execution_claimed, execution_claimed_unix,
               phase, phase_sandbox_id,
               runtime_vswitch_port, runtime_floating_ip, runtime_port_mac,
               runtime_envd_access_token_enc, runtime_prepare_json,
               execution_result_json, created_unix, finished_unix,
               cancel_requested_unix, delete_requested_unix
build_mmds_route_secret_values
               build_id PK/FK builds(build_id) ON DELETE CASCADE,
               routes_digest, revision, ciphertext, updated_unix
```

Builds is durable authority for registration/execution admission and execution state, plus status/index/alias within retention; it is not a permanent template catalog ([Template IDs and artifact authority](#artifact-identity)).

Immutable resources_* belongs to Build execution/admission; final Sandbox resources belong to Create config in metadata_json and neither derives from the other. Instance_config_enc encrypts registration envVars (portable launch env for Sandbox targets) together with credentials input used only by memory C. Historical secure values remain in that encrypted state and original registration replay identities; they do not configure execution or constrain the output target, and new public requests cannot set them. Readers still separate environment and credentials before target validation/portable projection. Execution_claimed and runtime/phase fields reconstruct usage and fence live units before releasing claims. Additive migration adds runtime_prepare_json; exact-run CAS commits it with the runtime port and terminal/cleanup clears both.

Startup first idempotently initializes the schema, including MMDS value tables, then checks for `builds.instance_config_enc`. An incompatible development database missing that column is rejected before Build-row queries and subsequent additive column migrations, with no plaintext backfill or dual reader. Supported databases independently gain Build `runtime_prepare_json`, `registration_request_digest`, `finished_unix` and Sandbox `dead_unix`. Existing terminal records whose timestamp is zero receive a complete retention window starting at migration. This does not require rebuilding every database on startup. Each MMDS owner has at most one secretbox ciphertext row and shares the [Node credential model](node.md)'s AAD/transaction/CAS/cleanup contract.

Builder reconciles in the same startup gate. All live ownership is reconstructed before task bootstrap/results pass buildRecoveryReady:

- Bound run_id with no port is valid preparing. Adopt the same live run-builder and restore completion ownership. Artifact tasks may retrieve bootstrap or resubmit the same summary; conductor never reads artifacts.
- Port plus valid runtime_prepare_json is prepared/pipeline-running. Restore final BuildSpec from frozen network/resources. Same-digest retries neither reattach nor inherit changed node defaults.
- Port with absent, corrupt or unknown-schema preparation requires exact-unit fencing, detach and terminal failure; never invent potentially mismatched configuration.
- A durably accepted execution_result_json takes precedence over preparation recovery: fence worker and finalize that result without rereading snapshots. Task/host preparation, pipeline and result reporting share the original execution_claimed_unix+total_timeout deadline. The following 60 seconds is only for fencing/host cleanup; restart extends neither budget.

Build rows store no directory paths. Derive both Build directories from BuildID and current RunRoot/BaseRoot. Every terminal path fences the exact unit/cgroup, waits for any dynamic phase reservation, detaches and removes both directories. Durable ownership remains until cleanup is complete; terminal commit atomically clears RunID/result and releases the execution claim. Phase child cleanup is not final correctness authority. Node database, config socket and runner pidfile are outside object directories and unaffected by object RemoveAll.

A slow directory removal does not prevent another Build or Sandbox from acquiring the released port. The node permits reuse once the Connector confirms release and SQLite clears the old assignment. If the release outcome is unknown, allocation stays blocked until a retry confirms it. For a recovered Build whose only remaining ownership was its runtime, the same SQLite update sets `runtime_cleanup_pending`. Delete stays pending and a restart resumes directory cleanup without detaching the port again. The terminal transaction clears this flag.

Shared SQLite infrastructure and the terminal reaper remain in [node reliability](node.md#recovery); this section owns the Build schema and recovery. Build rows are retention-bounded execution/status/alias records, not a permanent template catalog. Published canonical template references remain usable independently of their Build row.

<a id="cancellation-budgets-and-recovery"></a>

### Cancellation, budgets and recovery

Registration usage counts only status IN (registered, waiting, building) with both intent timestamps zero. Execution usage counts every execution_claimed=1 row regardless of status or intent. Counts and CPU/memory/storage vectors, actual admission SQL, management, metrics and node reports use these same definitions. Waiting count and oldest waiting include only executable entries. Accepting cancellation/deletion releases registration capacity at commit; execution capacity remains until exact unit stop, local cleanup and PutBuildTerminal succeed. Normal success, failure and timeout still clean up automatically. Capacity changes wake the existing FIFO pool and node usage reporting with coalesced notifications; periodic checks remain the fallback.

The existing process-local execution owner is installed before claim publication. Intent stops further trigger/claim/assignment/bootstrap/prepare/phase/result advancement, and notifies that owner to stop the exact RunID unit, including phase VMs and helpers. Host preparation exits or rolls back its uncommitted resources before that same owner cleans the exact network, runtime entry, BuildRunDir and BuildBaseDir. After unit stop, cleanup reads the durable PhaseSandboxID and waits for the existing resource controller reservation to disappear. If runtime fields are the only remaining ownership, they stay durable through both directory removals and are conditionally released in PutBuildTerminal. Build locks cover short identity and database/event commits, never unit stop or directory removal. Cleanup CAS remains valid after cancellation. HTTP disconnect does not revoke accepted intent; cleanup uses independent bounded external-operation contexts.

Cancellation and result acceptance are ordered durably: cancel-first rejects new results and finishes with reason `build cancelled by user`; result-first keeps the accepted success/failure, including identical result replay, while stopping and cleaning. Direct Image reuse follows the same terminal condition. Old callbacks cannot upsert deleted rows or affect a replacement transient identity. Database commits precede observation; only actual hard deletion emits BuildDelete. Error removal from an observer collection is a separate fact.

Cleanup completes before PutBuildTerminal releases the claim; capacity notifications follow the commit immediately, and conditional hard deletion follows under the existing registration/retention fence as a separate commit. A registration replay waiting on terminal publication cannot reinsert the deleted identity. A final DELETE failure preserves delete intent without charging execution again. Immediate retry, bounded lifecycle compensation and startup recovery continue without waiting for terminal_ttl. Stop/unit-liveness readback/detach/directory/terminal failures retain necessary ownership for retry. Startup handles cancel/delete before adopting a pipeline: stop live units, clean exited units, delete owner-free marked terminal rows, never reread source artifacts for cancelled work or reset the original execution deadline.

The two intent columns migrate additively as INTEGER NOT NULL DEFAULT 0; existing rows start at zero. Registry retains immutable registration transient ID separately from result PersistID and resolves group + transient ID to the original node. An older owner ref with a missing transient field is filled only from its still-matching route/binding. Provisional insertion, registration ACK/rejection and replay ref refresh compare the original identity and current revision so delayed work cannot replace a successor. Full node sync refreshes the projection under existing Registry bindings and removes missing rows after a lost BuildDelete. It does not reconstruct lost Registry ownership shards (cluster.md [State ownership and disaster-recovery boundaries](cluster.md#registry-state-ownership-and-disaster-recovery-boundaries)). Router forwards Query and Builder Header unchanged; node ownership is authoritative. Unavailable nodes, incomplete projection or failed authoritative lookup return service errors and never cause reassignment or speculative deletion.

Upgrade node/router/Registry writers together under the existing version coordination. Before reverting to a writer that does not understand intent, stop new cancellation/deletion acceptance and converge all pending operations using the current version. An additive schema alone does not make rollback safe while intent remains. No long-term dual writer, new task table or compatibility service is required. Published canonical img/sbx/snp references, existing Sandboxes, downstream fromTemplate and other Builds sharing an artifact remain usable after record deletion; remote content is never removed.

Managed sandbox checkpoint cleanup does not run between Build phases. A phase may still read an earlier stage's S/E, so stage inputs and arbitrary FileSink outputs retain their existing owner. Terminal Build cleanup fences the exact runner and releases stage resources before the existing BuildBaseDir finalizer removes the owned checkpoint directory. Failure, cancellation and restart retain that finalizer's durable ownership; no shared publication ref is deleted.

Workspace writes made by B are discarded after B; root-filesystem build results persist. With memory=false, the final root and initial frozen disk table publish directly as E without C. With memory=true, C starts from that same initial disk table and final root; an ordinary E+S snapshot preserves C's disk writes in both outputs. Empty slots, geometry, mounts and existing binding/source IDs remain intact. Builder creates no checkpoints and performs no pre-B whole-machine export.

On recovery, valid inherited/empty-slot plans continue. Incomplete persisted tasks requiring new media fail individually and their units stop without blocking other recovery. Already accepted execution results and completed facts keep existing idempotent handling.

<a id="checkpoint-publication-reports"></a>

### Checkpoint publication reports

The builder invokes `sandbox-ctl publish --json --quiet` for a checkpoint S and
validates the S/E reference report before accepting the checkpoint. Roots must
be portable and have the expected logical role. `refs:true` requires complete
`snapshotRefs`/`sandboxRefs` sets and `removedRefs`; false omits all collections.
Only the exact legacy shape without `refs` is normalized to false, dropping
its old difference. Sets and removals must be sorted, unique and safe public
refs, and no removal may remain in a final set. Invalid/trailing JSON,
missing roots and polluted stdout fail the build publication. Progress stderr is
kept separate. The builder continues returning its canonical `snp` TemplateID;
Export's additional HTTP report fields are documented in
[node publication and migration](sandbox-lifecycle.md#publication-and-migration).
Direct image/Sandbox `PublishSource` calls keep their existing role/ref contract,
source ownership and streaming behavior. Reporting introduces no payload cache,
extra staging files, GC or deletion authority.
