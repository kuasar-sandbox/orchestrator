[English](sandbox-lifecycle.md) | [简体中文](sandbox-lifecycle_zh.md)

<a id="overview"></a>

# Sandbox lifecycle

Use this contract to create, inspect, pause, resume, reset, delete, export and import a Sandbox. Public acceptance, durable identity and retained data are defined here; host service setup belongs to [node operation](node.md), credentials and guest access to [access and proxy](node-proxy.md), and template production to [Build](node-build.md).

**Read by task:** [Capture and resume choices](#lifecycle-decisions) · [Node HTTP API reference](node-api.md) · [Lifecycle details](#sandbox-api) · [Identity](#create-identity) · [Pause](#capture-and-pause) · [Resume](#resume) · [Reset and retention](#reset-and-retention) · [Export and migrate](#publication-and-migration) · [Request inputs](#request-configuration) · [State ownership](#state-and-ownership)

<a id="recommended-workflow"></a>

## Recommended application workflow

1. **Choose and retain a real template.** Use the canonical ID from a successful [Build](node-build.md#client-workflow). Choose Image for a cold image start, Sandbox E for a cold start with captured disk/configuration, or Snapshot S to restore initialized memory. Keep the referenced artifacts and their tenant keys available.
2. **Decide persistent inputs before Create.** For direct Node Create, put the application environment in the top-level JSON field `envVars`. Set resources, [network/egress](#network-and-egress) and any [workspace](#workspace-storage) through their request headers or body metadata namespaces. To hand data to another sandbox, declare a workspace with an explicit disk size or source. For Create through Router, check the [request input matrix](cluster.md#request-inputs).
3. **Create once and retain the returned SandboxID.** HTTP 201 accepts durable `starting`; it is not a guest-readiness result. Use the normal [SDK command/file path](node-proxy.md#connect-a-client). If startup fails or a request times out, inspect the original identity and execution result before creating a replacement. Caller-selected identity has [conflict semantics](#create-identity), not unconditional idempotent replay.
4. **Pause and reconnect with the intended state.** The default memory pause retains S and its paired disk E. `memory:false` on Pause retains disk/configuration without running memory. On Connect, omit memory to use the retained source, require `memory:true` only when S exists, or choose `memory:false` for a cold restart from E. Wait for the requested operation and inspect state instead of assuming a transport timeout rolled it back.
5. **Share the intended object.** To hand over one data disk, sync application writes, pause the source and [export/attach its workspace](#workspace-storage). To move a whole paused sandbox or publish it as a template, use [export/import](#export-import-command). Workspace consumers get private writable layers; exporting a disk does not create a shared concurrent writable filesystem.
6. **Finish or preserve explicitly.** Delete when the sandbox and its owned local data are no longer needed. Delete acceptance can precede physical cleanup, and the same node-local ID remains occupied until cleanup completes. Use `--keep-source` to retain the sandbox when exporting its current paused source. Exporting a named checkpoint consumes that checkpoint on success and retains its parent sandbox. Check [export source and retention](#export-source-retention) before running the command. Canonical remote artifacts have their own retention lifetime.

For a `dead` sandbox with useful data, inspect the execution result and [Reset/retention choices](#reset-and-retention) before Delete. Reset creates a cold-startable paused E; it does not restore the failed process's memory.

<a id="lifecycle-decisions"></a>

### Decide what to start, save and resume

| Operation | Choice | What to check |
|---|---|---|
| Create | Start from an Image, a Sandbox E with disk and portable configuration, or a Snapshot S with memory. | Save the returned SandboxID and check runtime and application readiness after acceptance into `starting`. |
| Pause | `CaptureKind` selects S with its paired E, or E alone. | `ResumeSource` holds the exact saved root. A Snapshot also identifies its associated E. |
| Resume / Connect | `ResumeMode` selects `auto`, `memory` or `cold` from the available source. | Once accepted, `LaunchMode` records the actual `image`, `memory` or `cold` launch. |
| Wake | Triggers Resume. The trigger supplies neither a mode nor authorization. | `ResumeTrigger` distinguishes `connect`, `wake`, `route`, `exec` and `exec-session` in logs and metrics. |

<a id="reading-path"></a>
<a id="public-api"></a>

## e2b API contract

Base URL is `https://api.<domain>`. Authentication accepts **X-API-KEY** for SDKs or **Authorization: Bearer** for CLI builds, parsing both identically. APISecret signs keys through e2b-key-ctl gen-apikey; conductor verifies their MAC to identify tenants without a static api_keys table ([Credentials and ownership: encrypted APISecret/ManifestKey pairs](node-proxy.md#credential-model)).

**Ownership:** ID-based operations verify the API-key MAC against the resource row's decrypted APISecret. Mismatch returns **404**, hiding another tenant's existence. Create/build/import additionally require the complete APISecret/ManifestKey pair to be allowlisted, otherwise **403**.

<a id="sandbox-api"></a>

## Control plane: sandbox lifecycle

The [Node HTTP API reference](node-api.md) lists every control-plane method, path, request and response. To export data, choose [the entire sandbox](node-api.md#sandbox-export) or [one workspace](node-api.md#workspace-export).

| Operation | Method and path | Contract |
|---|---|---|
| Create | POST /sandboxes → 201 | Body templateID/timeout/metadata/envVars/optional idleTimeout/autoPauseMemory/autoReset plus optional X-Kuasar-Sandbox-* headers. Set `checkpoint.max_checkpoints` through the checkpoint Header/metadata namespace (positive integer, default 1; [Checkpoint policy input](#request-checkpoint)); a top-level `max_checkpoints` returns 400. Omitted/null/true autoPauseMemory captures S at TTL; false captures E, without changing explicit Pause's default. 201 is durable starting acceptance and does not wait for runner/runtime/envd. e2b returns Envd/Traffic/Forward tokens; bare returns Forward only |
| Get | GET /sandboxes/{id} | Includes state/startedAt/endAt/metadata, autoReset, optional deadAt/executionResult/autoResetError ([Termination, Reset and retained data](#reset-and-retention)) |
| Usage stats | GET /sandboxes/{id}/stats/usage | Shared native current/saved/history reader; lossless integers and coverage, online owner/offline locks, no Wake or sampling |
| Resource stats | GET /sandboxes/{id}/stats/resource | Read-only effective resource specification and host VMM counters, with observed node reservation; sparse JSON, no guest access |
| Metrics history | GET /sandboxes/{SandboxID}/metrics?start=...&end=... | Exact SandboxID ownership, opaque live telemetry UDS forwarding; 503 when unavailable, no Wake/Resume; [E2B contract](observability.md#e2b-metrics-history) |
| Traffic stats | GET /sandboxes/{id}/stats/traffic | Final node Proxy's current parking/connected and conservative idleSince; no Wake/Resume |
| List | GET /v2/sandboxes | Tenant-scoped state/limit/nextToken query. Omitted state lists running/pausing/paused; explicit states support diagnosis. x-next-token pagination; items include cpuCount/memoryMB/diskSizeMB and ISO-8601 startedAt/endAt. CPU/memory retain capacity/SKU meaning, not headroom |
| Kill | DELETE /sandboxes/{id} → 204 | Non-owner returns 404. Atomically transfer complete ownership into deleting, withdraw business routing and publish a deleting management projection before response. Finalizer cancels launch, fences runner/source users, detaches under allocation fence, removes all owned RunDir/BaseDir data, then hard-deletes the parent and management location. Pending repeats are idempotent |
| Reset | POST /sandboxes/{id}/reset → 204 | Wait for durable E-only paused; already E-only paused is idempotent. Other non-dead states conflict (409), owner mismatch is 404, unavailable/invalid current disks fail with 422 and retain dead. No VM launch ([Termination, Reset and retained data](#reset-and-retention)) |
| Resume | POST /sandboxes/{id}/connect | Body timeout in seconds and optional bool/null memory. Kuasar maps nil to auto, true to memory, false to cold. Paused atomically becomes starting with durable launch_mode before response. Missing targets may synchronously import paused state from X-Kuasar-Migration-Token, then use the same admission. Response does not wait for launch |
| Exec session | POST /sandboxes/{id}/exec-sessions → 201 | X-API-KEY only. Mint execAccessToken; optional ttlSeconds, CEL conditions and X-Kuasar-Migration-Token. Does not create a guest process |
| Pause | POST /sandboxes/{id}/pause → 204 or 200 with checkpointID | checkpoint/ifIdle default to false ([Capture and Pause](#capture-and-pause)). Omitted/null/true memory saves Snapshot S; false saves Sandbox E. False with snapshot-only merge/drop fields returns 400; ordinary already-paused or starting returns 409; default memory Pause adopts resource-paused state without recapture |
| Timeout | POST /sandboxes/{id}/timeout | Body timeout in seconds resets TTL; starting permits a narrow-field update |

Standalone Connect and Timeout accept integer seconds from `0` through `9223372036`.
Out-of-range values return 400 before import, resume or deadline changes. Connect
with `timeout: 0` makes no explicit deadline override; Timeout with `timeout: 0`
sets the deadline to now. Create retains its nonpositive-value node-default
selection; the resolved timeout and any Hook replacement must also fit the upper
bound before Sandbox admission.

The E2B [Create](https://docs.e2b.dev/api-reference/sandboxes/create-sandbox), [Pause](https://docs.e2b.dev/api-reference/sandboxes/pause-sandbox) and [Connect](https://docs.e2b.dev/api-reference/sandboxes/connect-to-sandbox) APIs describe TTL capture and explicit memory selection. On Kuasar, Connect without a memory preference uses the paused source, and authorized traffic can wake either E or S. Upstream restricts traffic-triggered resume for filesystem-only snapshots.

Create templateID accepts a persistent ID ([Template IDs and artifact authority](node-build.md#artifact-identity)), registration-time transient ID, or a ready Build's name/alias. The latter two resolve to persistent ID before the common path. envdVersion is `0.6.1` for e2b and compatibility stub `0.1.0` for bare (SDKs require at least 0.1.0). Bare has no envd or Envd/Traffic tokens. Both profiles return a separate forwardAccessToken signed at creation and persisted with the Sandbox.

Create preserves the existing response body without adding state; response/cache/background worker use distinct copies. Get can show starting or cleanup-pending deleting. Default List selects running/pausing/paused; explicit starting/deleting/dead supports diagnosis. Running Connect is idempotent: an explicit timeout can extend an existing finite deadline, but cannot shorten it or replace an unlimited lifetime. Use SetTimeout to explicitly shorten the deadline. Starting Connect applies only explicit timeout updates and starts no duplicate attempt. Paused Connect durably accepts resume before returning, so success may correspond to starting but never the old paused state.

Every successful standalone Connect, including Running, Starting and imported targets, waits for the current Proxy registrations to apply the preceding route updates and acknowledge an ordered barrier. It does not wait for runtime or envd readiness; the first data request can park on Starting. The existing park timeout, caller cancellation and node shutdown bound this wait. A route-barrier failure returns 503 without undoing timeout updates or resume acceptance that already committed; accepted launch work continues independently. This response fence does not change the cluster CmdConnect acceptance/ownership protocol.

Explicit timeout updates on a paused sandbox or a resume in progress survive failed attempts and conductor restarts. A retry without an override keeps the same absolute deadline, including one that has already elapsed. A new explicit selection takes precedence. The exact runner's transition to running consumes this selection. A later ordinary pause can use the node default again.

On upgrade, the node adds a nullable `resume_deadline_intent` column. Existing paused rows keep ordinary re-arm behavior. If an older interrupted resume rolls back from starting, its accepted deadline is preserved. No token or API change is required. The immediately preceding conductor with an otherwise compatible schema can open the upgraded table. Its running transition also clears the marker. During rollback that binary still uses its original in-memory policy, so send the intended timeout explicitly on retries.

The complete Exec session request, CEL conditions, credentials and failure semantics are defined in [access and proxy](node-proxy.md#exec-session-api).

<a id="create-identity"></a>

## Create identity

The internal Build MMDS route cache uses a disjoint namespace, so legal caller IDs beginning with `build-` remain supported.

A direct conductor `POST /sandboxes` can select its node-local SandboxID and,
optionally, an independent StableID. This is a creation-time configuration input,
not an identity reservation API or idempotent result replay.

**Two equivalent inputs**

Use the existing namespaced metadata carrier (the value is a JSON **string**):

```json
{
  "templateID": "<canonical-template-id-or-alias>",
  "timeout": 300,
  "metadata": {
    "kuasar-sandbox.identity": "{\"id\":\"worker-42-instance-3\",\"stable_id\":\"worker-42\"}",
    "application": "worker"
  }
}
```

Alternatively, supply the same identity object through the configuration Header:

```http
X-Kuasar-Sandbox-Identity: {"id":"worker-42-instance-3","stable_id":"worker-42"}
```

No new top-level Create body field is introduced. SDK callers can use their
existing `metadata` option. The Header overrides the **entire** metadata identity
object; it does not merge individual fields. Both supplied input layers must be
valid, so a valid Header cannot hide malformed identity metadata.

For example, metadata `{"id":"body-instance","stable_id":"body-stable"}`
with Header `{"id":"header-instance"}` selects `header-instance` for both the
local ID and effective StableID. Header `{}` clears both lower-priority choices
and uses normal defaults.

**Field contract**

| Input | Node-local SandboxID | Effective StableID |
|---|---|---|
| Absent identity or `{}` | New UUIDv7 | Node-local ID |
| `id` only | Supplied `id` | Node-local ID |
| `stable_id` only | New UUIDv7 | Supplied `stable_id` |
| Both fields | Supplied `id` | Supplied `stable_id` |

An empty string field means unspecified. An absent StableID remains empty in the
stored optional field; `Sandbox.StableID()` supplies the local-ID fallback.

Nonempty `id` and `stable_id` fields in Create identity configuration follow the
`ValidLocalSandboxID` contract: 1..57 bytes, lowercase ASCII letters, digits and
hyphens, starting and ending with a letter or digit. The exact pattern is
`^[a-z0-9](?:[a-z0-9-]{0,55}[a-z0-9])?$`. Uppercase, dots, slashes, whitespace,
NUL and longer values are rejected rather than normalized. Migration-token
encoding retains its historical StableID contract; node Import admission
independently enforces the same 1..57-byte format ([Credentials and ownership: encrypted APISecret/ManifestKey pairs](node-proxy.md#credential-model)).

The object accepts exactly `id` and `stable_id`. Empty Header values, non-object
JSON, null (including null field values), duplicate Headers, duplicate or unknown
JSON fields, trailing JSON, invalid ID strings and non-string fields return 400.

The Create response's `sandboxID` remains the **local** ID. Node lifecycle URLs,
Proxy host/header addressing, local paths and route-table keys use that ID.
StableID is not a lookup alias or a separate endpoint. Merely selecting StableID
without `id` does not provide local-ID deduplication or a predictable local URL.
There is no required string relationship between the two IDs; `-g0` is not an
input format imposed by conductor.

**Scope and ownership**

Identity is interpreted once for this Create request and removed from the
metadata passed to the Hook and stored on the Sandbox. Dedicated `Sandbox.ID`
and `StableIDValue` fields are authoritative afterwards. Ordinary application
metadata is preserved. Templates, group defaults and placement defaults cannot
supply inherited identity; `MergeCreateMetadata` admits it only from the current
request.

Selecting an ID grants no permission and does not create cluster ownership.
Direct conductor Create remains `OriginDirect` with `Cluster == nil`, even when
the conductor is connected to a Registry. Existing credential-pair allowlisting
and API-key ownership checks are unchanged.

Create Hooks see the final local ID in the protected operation envelope. They
cannot change it or reintroduce `kuasar-sandbox.identity` into mutable metadata.
Other supported request changes are revalidated as before. The final StableID is
set before generating any sandbox credentials.

Default ServiceSecret is derived from APISecret and StableID; the forward token
is bound to that StableID. Reusing a StableID with the same default credential
inputs therefore does not automatically invalidate all old credentials. StableID
is a security-relevant stable identity, not an arbitrary display label.

| Entry point | Identity configuration |
|---|---|
| Direct conductor Create | Accepts metadata and Header |
| Direct or cluster Build registration | Rejects explicit identity with 400; never stores it in a Build or template |
| Cluster Router public Create | Rejects both carriers; Registry retains identity allocation authority |
| Trusted node-link Create | Uses existing typed `SID` and cluster StableID fields; rejects an identity namespace in `Config` |
| Import / Connect | Existing target-ID and migration-token semantics remain unchanged; no new identity override |

**Conflict, retry and deletion**

Create is insert-only. A retained row in any state, or an active launch owner for
the local ID, prevents a second creation. At the identity-conflict stage both
sources are classified as 409 with the existing message response shape:

```json
{"message":"sandbox already exists"}
```

The loser never replaces the existing record, cancels the winner, tears down its
resources or returns its credentials. Requests can still fail earlier for invalid
credentials/configuration or unavailable Proxy admission; conflict detection does
not reorder those checks.

409 is not a successful replay and does not assert that the existing object has
the same definition or originated from this request. After a lost response the
caller can use the known local ID and its existing credentials to query the
object and handle its state. There is no stored Create-result replay. This is
node-local conflict protection, not cross-node global uniqueness.

A failed Create can retain a `dead` row: for example, the Proxy route barrier can
fail after durable starting admission. That ID remains occupied. Deleting or
requesting deletion is not automatically equivalent to having completed cleanup;
reuse is possible only after the existing finalizer/retention has actually
released the row and active launch ownership. Create never implicitly resumes,
replaces or cleans an existing object. The unchanged list cursor orders by local
ID, so caller-selected IDs do not imply creation-time order.

**Shared implementation**

Direct API and trusted node-link adapters retain their own authentication,
template ownership, timeout and MMDS boundaries. They share pure configuration
normalization, final Sandbox construction and `acceptFreshLaunch`. Cluster
prechecks return independent parsed output instead of modifying `Command.Config`.
The direct template alias policy and the cluster canonical-template restriction
remain distinct; no new public Hook or wire protocol is introduced.

Common admission still claims launch ownership, atomically inserts the Sandbox
and optional MMDS values, publishes starting, waits for the Proxy route-applied
barrier, and only then schedules the asynchronous launch. Direct HTTP returns 201
for this durable acceptance, not guest readiness. Node-link returns its accepted
ACK at the same boundary; `CreateCluster` remains a synchronous wrapper waiting
for that exact attempt.

See [Cluster Router](cluster.md#client-access) and
[Extensions](extensions.md) for the surrounding contracts.

<a id="stable-identity"></a>

## Stable and node-local identity

- **Stable and local identity:** Sandbox.ID is the node-local store/runtime/route lookup key. StableID() preserves sandbox identity across local-ID changes. Ordinary standalone Create leaves StableIDValue empty, so the helper falls back to Sandbox.ID. Standalone import with another target ID changes only Sandbox.ID and preserves source StableID/service credentials. Identity-preserving migration/copy may produce several local rows sharing StableID; stable_id is neither UNIQUE nor a reverse-lookup index. In a cluster, local ID is NodeSandboxID and StableID is Registry's public SandboxID. Same-node resume retains both; cross-node migration/replacement changes only NodeSandboxID. Forward/Exec KAT sid always binds StableID; a copy is not thereby an independently authorized fork. Publication locations are also keyed by StableID ([Publication, templates and migration](#publication-and-migration)): a re-export after an import changed the target ID lands in the same directory, and every cluster generation shares one directory. Import admission validates a token-carried StableID as an opaque id (types.ValidLocalSandboxID), rejecting malformed identities at import instead of failing export-time Resolve.
- SQLite directly uses stable_id without probing/migrating legacy identity columns or dual reads/writes. Incompatible old preview databases must be explicitly rebuilt according to the schema boundary.

<a id="create-acceptance"></a>

## Create acceptance and asynchronous launch

Synchronous Create performs request validation and pure parsing, selects the requested or generated identity and materializes tokens, claims in-process launch ownership, then inserts `starting, run_id=""` with empty network fields and caches/publishes starting. It sends `route_barrier` on that same ordered routesync stream, waits for the current Proxy master to apply the preceding Upsert and ACK, and revalidates the registration lease before scheduling launch and returning HTTP 201. This means durable acceptance plus enough applied Proxy identity data to authenticate and park traffic. It does not mean a runner is assigned, runtime/backend is ready, or e2b `/init` completed. No Proxy, disconnection, apply failure or timeout returns 503. Before starting resources, cleanup removes this object's RunDir while retaining BaseDir and any formed data, then exact-owner CAS commits dead plus automatic responsibility and publishes a non-routable dead management Upsert.

The cold-image background path retains its single-stage fast path: prepare resources/network/YAML, then allocate a RunID from the runner pool. Artifact launch first creates directories and binds `ready.sock`; the pool commit callback binds an exact RunID with `starting AND run_id=''` CAS. The assigned parent immediately connects readiness and obtains bootstrap using its already-locked RunID pidfile. After authentication, ManifestKey overrides its environment. Based on E/S kind and LaunchMode, the task opens the root, selects PreparedSource and submits a non-secret capacity/network/ref-closure summary. The sole launch worker then resolves resources/network, attaches networking, persists ownership with `starting AND run_id=<exact>` CAS, writes root-credential-free YAML and returns the final LaunchSpec. The resident runner appends its retained ref-locations and starts `sandbox-ctl run` as a direct child. While the parent waits for that child, conductor independently consumes the strict runtime readiness wire, performs e2b `POST /init` for environment/default user and commits `running` with an exact-RunID CAS before opening traffic. Only when the child later exits does the parent's single Wait return and its bounded result report begin.

<a id="workspace-storage"></a>

## Workspace storage

The [Workspace HTTP API](node-api.md#workspace-api) covers listing, attaching and exporting disks. See [Export one workspace](node-api.md#workspace-export) for a complete HTTP request.

A workspace gives one named data disk one or more paths inside the guest. An application can write to these paths, pause sandbox A and pass the disk to sandbox B. B can use different guest paths. Each consumer gets its own writable layer.
Workspace mounting does not change on-disk ownership or mode bits, and the declaration has no UID/GID override. If the workload runs as a non-root user, prepare the disk root and selected subpaths so their Unix ownership, mode bits or ACLs grant that workload UID/GID access; otherwise the mount may succeed while application reads or writes fail with permission errors. For the distinction between disk capacity and Guest filesystem occupancy, see [Workspace filesystem occupancy](observability.md#workspace-filesystem-usage).

Declare workspaces in the existing `POST /sandboxes` or `POST /v3/templates` request. Send a JSON array in `X-Kuasar-Sandbox-Workspace`, or encode the same array as the string value of `metadata["kuasar-sandbox.workspace"]`. The header takes precedence. For example, send this array as a single-line header to reserve a device before assigning work:

```json
[{"name":"project","mounts":[{"path":"/data","subpath":"src"},{"path":"/work/results","subpath":"results"}],"slot":{}}]
```

Each `path` is an absolute guest directory. Each `subpath` is relative to the disk root. Omitting `subpath` mounts the root. Choose non-overlapping guest paths across disks and non-overlapping subpaths within each disk. A sandbox supports eight extra disks in total. Public sandbox and template metadata retain the names and mounts.

| Create choice | Result |
|---|---|
| `"slot":{}` | Reserve an unattached device and its guest paths. The disk supplied on attach determines its size. `"slot":{"size":"8GiB"}` requires exactly that capacity. |
| `"disk":{}` | Use `sandbox.boot.workspace_diff_template` if configured; otherwise create an empty ext4 using an existing unbound fixed slot's capacity. A dynamic or new device without a configured template has no default capacity and is rejected. |
| `"disk":{"migrationToken":"…"}` | Initialize a private writer over the disk exported by another sandbox with the same tenant credentials. |
| `"disk":{…DiskV1…}` | Use a complete authorized disk with `kind:"disk"` and `version:1`. Include `base` and any `base_from_refs` in newest-to-oldest order, or use an authorized `diff_template`; `size` then asserts capacity in bytes. With no source or parents, a positive `size` creates a new empty ext4 and takes precedence over the configured workspace template. |
| Neither field | On an image, reserve a dynamic slot (`"slot":{}`). On a sandbox or snapshot template, inherit the captured device and its data. |

An explicit creation size keeps the existing DiskV1 wire shape: `size` is an
integer byte count, and `kind`/`version` remain mandatory. For example:

```json
[{"name":"project","mounts":[{"path":"/data"}],"disk":{"kind":"disk","version":1,"size":10737418240}}]
```

This request is equivalent to adding
`"diff_template":"mkfs://ext4?size=10737418240"` to that disk. It does not use
the node's default template. The generator's [template-reference contract](node.md#diff-template-references)
also applies to explicit `mkfs` references. A complete external template request
must still name the exact configured named-location workspace template; broader
host file or Store access is not granted by supporting more formats. Existing
base-layer authorization and migration-token rules are unchanged. `slot` and
`disk` cannot appear together in the same entry.

Only an explicit empty disk invokes defaults. An omitted disk inherits or
reserves a device; a migration token selects its captured data. The workspace
default never falls back to `overlay_diff_template`. A selected template that
fails to open, authenticate or match the target size fails the operation instead
of generating a replacement. During Create/Build, a request waiting for slot
capacity retains that private intent until the exact source topology is known.
Once a configured template has been selected, a later configuration change does
not alter that choice.

Both fixed and dynamic slots need autofs in the guest kernel to mount the disk on first access. A dynamic slot starts at zero capacity. If the VMM does not notify the guest of a capacity change, the running guest kernel must reread the device capacity on open. Without that support, attach can succeed while the first access to a workspace path fails. If the guest kernel lacks this support or its capabilities are unknown, use a fixed slot sized to match the disk you will attach. [Kernel support for dynamic slots](https://github.com/kuasar-sandbox/guest-runtime/pull/134).

On an SBX or SNP template, select an existing empty device by name, for example `[{"name":"project","disk":{}}]`. Omit `mounts` to inherit its topology. The conductor completes each requested host bind and waits for any pending lookup on its mount paths before reporting `running`. Use a captured attached device as it stands. When building a template that declares or inherits a workspace, specify `builder.target` at registration. For example, send `{"target":{"kind":"sandbox","memory":false}}` in the `X-Kuasar-Sandbox-Builder` header or as the string value of `metadata["kuasar-sandbox.builder"]` to produce SBX. Set `memory` to `true` for SNP. Omitting `target` fails even if a start or ready command is present.

| Operation | node-ctl |
|---|---|
| List devices | `node-ctl workspace list B --json` |
| Attach to an empty slot on a running sandbox | `node-ctl workspace attach B --name project` uses the default disk. Use `--disk-spec FILE` for a disk specification or `--token-file FILE` to read a migration token. |
| Export a named disk from a paused sandbox | `node-ctl workspace export A --name project` prints one line containing the token. Add `--json` for the full API result. |

Use the owner's `E2B_API_KEY`. Once A has synced application writes and paused, B can receive the disk through stdin:

```bash
set -o pipefail
node-ctl workspace export "$A" --name project |
  node-ctl workspace attach "$B" --name project --token-file -
```

Workspace export returns [the token and complete disk reference report](node-api.md#export-results) from the
same final DiskV1. `diskRefs` is sorted and unique, containing `base` and every
`base_from_refs` entry; capacity and recovery order stay in the unchanged kwt1
payload. There is no `diskRef` field at either layer. For example, a disk with
one immutable layer and no known removed references returns:

```json
{"result":"kwt1.…","refs":true,"diskRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

The HTTP/CLI JSON field changes from `token` to `result`; clients must update
even if they otherwise ignore unknown fields. Default CLI token output remains
compatible. The private storage helper calls the SDK directly and carries the
same DiskV1/report to core; it does not parse a `sandbox-ctl export` envelope.
`removedRefs` concerns only the selected disk and does not release the retained
source checkpoint. The [report consumption rules](#publication-and-migration)
also apply to Workspace.

Export captures the complete disk, including unmounted directories. By default A stays paused and can resume or be deleted after export. With `--checkpoint <id>`, the disk name and contents come from the retained version, even after A resumes. That version remains available for later exports. For memory pauses, the selected content comes from the paired disk artifact. After attach returns 204, a new access to B’s guest path can trigger the mount even if an earlier access started while the slot was empty. The guest mounts the filesystem on access and reports filesystem or subdirectory errors to the caller.

Workspace export shares the node's publication destination with sandbox export:
`checkpoint.remote.ref_location_parent` selects a named directory derived from
the source Sandbox's StableID; when unset, new layers go to the Manifest Store
selected by `manifest_config`. The API and CLI have no destination override.
The selected destination is passed to Sandboxer, which returns final portable
references. Named-directory export keeps the Manifest Bundle representation:
newly materialized layers share one Bundle and carry its final `@location`
selectors without a later reference rewrite in Orchestrator.
Already published immutable layers keep their original Store or named-location
references and order. Only private layers, or layers requiring format conversion
or compaction, are materialized at the selected destination. A newly written
Bundle need not contain the whole disk, and an already published disk need not
create a new Bundle. Export does not reopen retained parents to test their
availability. The receiving node must be able to read every referenced layer;
retain those published objects for as long as a disk or token depends on them.
Deleting the source Sandbox only releases its owned local data. Authenticated
workspace tokens may retain identified tarstream layers as well as Manifest
layers; inline disk requests still undergo the existing source authorization.
The `kwt1` token version is unchanged. Tokens retaining `@digest` or `@hmac`
layers require a receiver with this support; Manifest-only and Bundle-selector
tokens keep their existing compatibility.

An empty-disk Attach first reuses any saved default choice. On the first
selection, it uses the configured workspace template or queries the live owner
for the named unbound fixed slot's capacity. A dynamic slot's temporary geometry
is not a creation size. The complete normalized disk is saved before binding;
retries, pause/resume and subsequent node configuration changes keep that same
choice and private writer. An unavailable owner cannot cause an invented
capacity to be saved.

The list reports `unattached` for an empty slot, `attaching` while the conductor completes an attach to a published disk, and `attached` for the published disk after the operation. It includes `sizeBytes` when known. `sizeBytes` is the disk capacity in bytes, not filesystem used/free space, allocated blocks, host-side active data or shared-storage snapshot usage; the Workspace API does not expose those usage measurements. The `node-ctl workspace list` `BYTES` column reports the same capacity. Retry an attach with the same Workspace name and disk source. The API returns 409 for a conflicting disk or sandbox state and 503 when the disk state is unavailable.

<a id="capture-and-pause"></a>

## Capture and Pause

Call `POST /sandboxes/{id}/pause` on a running Sandbox. Choose the request body according to the state you want to recover.

| Goal | Example body | Outcome |
|---|---|---|
| Freeze the process and resume from memory | `{}` | Saves Snapshot S and its paired disk E. |
| Save disks for a cold start | `{"memory":false}` | Saves E only. |
| Retain this capture for separate export or deletion | `{"checkpoint":true}` | Registers the capture within quota and returns its `checkpointID`. Can be combined with `"memory":false`. |
| Check online Proxy traffic before pausing | `{"ifIdle":true}` | If a participating Proxy reports activity, Pause returns 409 and the Sandbox keeps running. |

Omitted, null or true `memory` selects S on explicit Pause. Only snapshot capture accepts `merge_ref` and `drop_caches`. For a disk Pause, the presence of `checkpoint_merge_ref` or `checkpoint_drop_caches` in the body or either corresponding checkpoint Header field returns 400, even for explicit null. Set `max_checkpoints` at Create.

**Expiry and idle pause.** Create's `autoPauseMemory` selects the TTL capture: omitted, null or true selects S, and false selects E. This policy is stored on the Sandbox independently of explicit Pause.

Create `idleTimeout` is a nullable instance policy, in integer seconds. Omission
or `null` disables it; `0` schedules immediately after a trusted idle observation;
a positive value waits from Conductor receipt. Negative, fractional, or values
above 9223372036 seconds return 400. For example:

```json
{"templateID":"<template-id>","idleTimeout":5}
```

Get/List and extension views expose the effective nullable value. Store, cluster
reservation/create, Resume, Reset and migration preserve it, including zero.
There is no runtime policy-update API. Each new RunID starts fresh observation,
including a newly running Sandbox that has never received a business request.

The automatic path requires complete, normal single-Proxy observation. It records
receipt t0 with BOOTTIME, waits the policy duration, then uses the common Pause
path with `memory=true`, `checkpoint=false`, `ifIdle=true`, `ifIdleSince=t0`.
At most one automatic Pause attempt per SID may wait for lifecycle/source access;
new observations replace the candidate without adding waiters, and are evaluated
after the old attempt retires. Duplicate idle notifications do not extend the
deadline; new idle, source changes,
missing statistics and restarts rebuild it. The timer holds no lifecycle lock.
While waiting it reads the immutable lifecycle cache; a due attempt rereads
authoritative policy and state from the Store under the SID lock.
The final synchronous Worker check catches short requests hidden by delayed
statistics. Rejected attempts can rearm without another business request; repeated
failures use bounded internal backoff. An unresolved durable pausing state remains
owned by the existing lifecycle recovery.

A later request uses existing park/Wake. Requests arriving after the Worker sample
may wait through capture and Resume, subject to the original `park_timeout`;
delivered business is never replayed. Streams, WebSockets and Native Exec remain
busy until final relay closure. Proxy traffic alone does not expose guest background work or traffic that bypasses Proxy. To defer idle pause during background work, register a positive [traffic hold](node-proxy.md#traffic-hold) and clear it when the work completes. Undeclared work can be frozen with the VM.

`idleTimeout` does not refresh `DeadlineUnix`, change TTL's `autoPauseMemory`, create
a retained checkpoint, or acquire resource recovery responsibility. A running
Sandbox with `ResourceObligation` is deferred until that responsibility converges,
then receives a fresh idle interval. TTL, resource pressure and explicit Pause
retain their own behavior. Upgrade Conductor, Proxy and cluster peers together
with [matching routesync versions](node-proxy.md#route-synchronization) before enabling this policy. Migration tokens with non-null
`idleTimeout` require a receiver that supports the field; omitted/null policy
keeps the existing token shape.

<a id="checkpoint-memory-saving"></a>

### Checkpoint memory saving

Both `checkpoint.mode=local` and `bundle` support whole-machine Checkpoint Holders.
Memory and disk-only Pause commit one immutable group and retire the exact original
Runtime before returning success. The group must be independently readable; disk
replay and memory saving may continue in the background. Memory capture also
transfers its confirmed Guest memory quota through durable Split. A disk-only group
has no MemoryID or Guest memory charge. The Holder runs outside the old runner's
cleanup scope, so old RunDir cleanup does not remove its service.

Checkpoint-enabled sandboxes require final memory Capacity at most 32 GiB, including
disk-only use. A successor may run against frozen disk views and write a private
cache before acquiring all active writers. A subsequent Pause waits for that disk
handoff outside lifecycle/source locks, supports cancellation and rechecks RunID;
it never waits for predecessor memory saving. Deploy matching SDK, node-ctl and
sandbox-ctl with the group-retirement protocol together.

Use a dedicated directory for active checkpoints. The effective user running
`sandbox-ctl` must own it. Disable group and other write access, for example
with mode `0700`. Directories containing `.holder` or legacy `.live` metadata
are subject to these checks. A standalone local snapshot can be read from a
read-only directory without creating Holder metadata there.

For managed memory checkpoints, make sure the runner can execute `busctl`
and reach the system bus. The Holder uses systemd to create a transient scope
under `sandbox-holder.slice`. If a pause stalls after Split, check the runner
journal and verify that the Holder PID has moved into that scope.

Resume and export use the shared content SDK. Pending content is read by READ RPC;
completed content uses the ordinary local artifact reader. No frozen source FD or
RAM pin is sent to a consumer. Resume has independent writable memory and a fresh
Runtime CID. File completion and resource release are separate authorities:
content records hold completion/deletion facts, while the node's CID account store
owns balances and settlement outside BaseDir.

R0, H0 and a successor R1 may coexist under one SID. R0's authenticated Split
atomically changes R0 memory to zero and H0 memory to R0's confirmed quota, in the
same source pool. H0 consumes no CPU, cache or VM slot. R1 is admitted independently;
it does not adopt, refund or absorb H0. Each further Pause transfers only its own
Runtime balance. Old Release/StateSync cannot overwrite R1. See
[client instances](node-resource.md#client-instances).

The original Runtime independently joins VMM exit, releases private mappings and
ends R0. It never waits for H0 localization. H0 ends content service after its I/O
and readers drain, then waits for source cleanup before its ordinary CID Release
can remove the fixed quota. If H0 dies first, the account remains charged until R0
has ended. If the provider dies without committed local output, that source is
unavailable; no file completion is inferred. Only the exact pausing run may
converge to dead after confirmed retirement. Already-paused rows and running
successors preserve their business state, and intact historical sources remain
usable.

After controller restart, cleanup waits for complete durable account and process
inventory. A stale token or unknown CID cannot acknowledge Release. The client
registers the same identity again and retries the same Release; a retiring R0 is
never re-admitted or installed as a fresh active budget. Recovery preserves fixed
H0 and retiring R0 balances, while active Runtime recovery initially charges
Capacity until its own StateSync. Malformed records and uncertain process or
cgroup identity retain diagnostics and responsibility.

Public checkpoint deletion releases the name/quota slot immediately, while open
views and descendants continue to protect content. Terminal deletion first fences
exact Runtime instances, then removes only unreferenced Holder tasks under the
complete source graph. It releases publication locks before waiting for I/O.
BaseDir removal requires all relevant CID accounts settled and reader guards
clear. A failed cleanup keeps its durable retry owner and does not recreate a
resource charge or silently erase a pending obligation.

The removed Pause inputs `noWaitForPreviousMemorySave` and
`NoWaitForPreviousMemorySave` return HTTP 400, including false or null. All managed
Pause captures still use checkpoint creation. Memory capture requires matching
SDK, sandbox-ctl and node-ctl with `client_instances_v1` and the matching lifecycle
contract; unsupported capability is an explicit error, with no synchronous
fallback. Drain old active runtimes, retained ledgers and source-FD sessions before
upgrading the components together. Startup rejects remaining legacy active
responsibilities. Old completed files remain readable without redumping. Before
downgrading to a reader that lacks the node-local descriptor, publish ordinary
portable S/E.

`ifIdleSince` optionally adds a continuous-idle threshold to `ifIdle=true`.
Use an RFC 3339 timestamp with a timezone (subsecond precision is retained).
Omitted/null keeps the existing behavior. A missing `ifIdle=true`, malformed
value, or timestamp later than receipt at the final Conductor returns 400 before
installing the gate. This condition is evaluated only for running instances;
starting/paused, including resource-paused, returns 409 without adoption.

The gate's synchronous Worker samples must prove zero parking and connected,
and `effectiveIdleSince <= ifIdleSince`. Busy or a later known idle baseline
returns 409; missing samples, empty participants, failed ACKs or indeterminate
historical clock evidence return 503. Rejection withdraws the temporary gate
without capture or durable pausing. Extension hooks cannot change this condition.
The cluster Router forwards the timestamp unchanged to the executing node.

`checkpoint` and `ifIdle` default to false. Every Pause first gates new traffic at the online
Proxy registrations and synchronously samples parking/connected counts from every worker.
IfIdle requires all reported counts to be zero (409 otherwise); ordinary Pause permits busy
traffic. No Proxy inventory is persisted. Registrations disconnected before the handshake
are ignored; disconnect/replacement/join during it or an incomplete ACK rejects Pause with
503 and republishes the authoritative state. The idle guarantee covers only these participants;
an empty online set does not wait for disconnected proxies.

The publishable `pausing` route also appears in full synchronization during preparation.
Proxy parks authenticated requests and sends Wake for both pausing and paused. Existing
transports remain valid during the handshake so canceling them cannot fabricate idle.
Conductor holds the SID lifecycle lock through capture, atomic pause/checkpoint commit and
cleanup before processing queued Wake. pausing→paused is normal progress, whereas
starting→paused remains a failed Resume.

Runner exit and Pause completion are independent facts. An exit report for the
current RunID is persisted and acknowledged immediately, including during
pausing or while paused cleanup still owns that RunID. It does not turn an
admitted Pause route into dead or veto a successful capture/paused commit.
The paused row retains the exit diagnostic; the finalizer rechecks state and
RunID under the SID lock and only finishes paused cleanup. Resume retires the
old result in both storage and live views, and a valid paused source remains
exportable. Reports from a retired RunID cannot change a subsequent run.
If capture succeeds but the paused transaction fails, the uncommitted operation
remains pausing for existing recovery; it must not be advertised as running.
Restart reconciles a managed retirement against its exact durable capture record.
A committed, retired and available capture finishes the paused/source transaction;
a physically released capture without a published file instead finishes the exact
pausing run as dead.

Each transition to `pausing` records the capture CheckpointID, including requests without
a retained checkpoint. A command that never started permits rollback. On error after
dispatch, the conductor checks committed sources first. For an uncommitted attempt,
the active runner must confirm an unchanged or recovered runtime for the same
SandboxID, InstanceID, RunID and CheckpointID. An exit result or a terminal decision
prevents rollback. A successful rollback preserves network and compute ownership and
the prior resume source. It also clears any resource recovery obligation and placement
created by that attempt in the same database transaction.

Recovery in progress keeps requests parked. After 30 continuous seconds of inconclusive
observations, the cleanup worker checks source, retirement and retained resources,
fences the exact run and applies the existing dead and automatic reset policy.
A terminal run cannot reopen. For a rolling upgrade, update Sandboxer and drain older
runners first. Older runners cannot confirm an individual attempt.

`checkpoint=true` atomically retains the immutable E or S/E pair with paused/source and returns
HTTP 200 `{"checkpointID":"<UUID-v7>"}`. Ordinary Pause still returns 204. Create option
`checkpoint.max_checkpoints` defaults to 1 and accepts positive integers through
`X-Kuasar-Sandbox-Checkpoint` or `metadata["kuasar-sandbox.checkpoint"]`
([Checkpoint policy input](#request-checkpoint)); the old top-level body field returns 400. Direct/cluster
Create, Reserve retries and replacements preserve the accepted policy; it does
not enter S/E or migration tokens. Named Pause checks quota before freeze and
again in the paused/source/holder transaction, returning 409 at the limit. Ordinary Pause neither occupies this quota nor replaces it.

Resume releases only obsolete versions not protected by the retained ResumeSource or a user checkpoint; a new no-ID Export after Resume
returns 400. A retained checkpoint survives Resume. Export accepts `checkpointID` in
`POST /sandboxes/{id}/export`; CLI uses `export-sandbox <sid> --checkpoint <id>`.
This selects the immutable capture independently of current runtime state. Concurrent Resume
does not preempt it. Successful export consumes the checkpoint, failure retains it, and
`keepSource=true` is invalid with an ID. Export leaves the sandbox intact. Alternatively,
`DELETE /sandboxes/{id}/checkpoints/{checkpointID}` consumes it directly (204; missing ID 404).
Consumption releases quota; files still required by the current ResumeSource remain, while
existing sandbox cleanup collects obsolete files and DIFF versions.

If Pause fails or its response is lost, use `GET /sandboxes/{id}/checkpoints` to discover committed retained IDs before deleting an unwanted capture. The metadata-only list survives Resume and restart; an empty list during an in-flight Pause is not proof of rollback. See [checkpoint discovery and cleanup](node-api.md#sandbox-api).

Checkpoints always belong to their sandbox and disappear with parent deletion.
Termination retains current disks, dependencies, the original ResumeSource and user checkpoints ([Termination, Reset and retained data](#reset-and-retention)).
The existing checkpoint schema still rejects databases missing `max_checkpoints`;
the Reset metadata upgrade is additive and defaults existing objects to autoReset=false ([SQLite state](node.md#sqlite-state)).

The existing SQLite registry migrates to composite `(sandbox_id, checkpoint_id)`
and a positive-integer quota constraint, preserving rows, parents, foreign keys,
indexes and triggers. Export/delete consumes only the selected ID, retaining it
on failure. Name removal frees quota first; descendant dependencies retain backends.

Cold startup and restore use `run --enable-checkpoint`. The node leaves the
format unset on run, checkpoint creation and Live pre-receive. New E/S
descriptors and automatic Live inputs use local tarstream under `crypto.local`.
A pre-existing valid provider or completed Bundle remains reusable. Disk
checkpoint creation pins versions without generating a payload.

```text
CaptureSnapshot:
  sandbox-ctl checkpoint create --snapshot=true --json --path-id <sid> \
    --run-root <run-root> --checkpoint <UUID-v7> [--merge-ref=...] [--drop-caches=...]
  -> ResumeSource{kind:snapshot, ref:<actual S basename + identity>, sandboxRef:<actual E basename + identity>}

CaptureSandbox:
  sandbox-ctl checkpoint create --snapshot=false --json --path-id <sid> \
    --run-root <run-root> --checkpoint <UUID-v7>
  -> ResumeSource{kind:sandbox, ref:<actual E basename + identity>, sandboxRef:""}
```

Checkpoint creation returns the producer's actual identities: `--snapshot=true --json` returns
`{checkpointId,snapshotRef,sandboxRef,removedRefs}` and `--snapshot=false --json` returns
`{checkpointId,sandboxRef,removedRefs}`. The node verifies the returned ID against the requested UUID. Capture removals are `[]`. A previously captured Snapshot Bundle can carry
the S and E selectors in the same physical file. Local refs retain their identity
qualifiers but expose only basenames; the checkpoint directory is execution
context derived from its owner. The adapter
validates the complete structured result before committing pausing→paused;
Snapshot stores the actual S/E pair, while E-only capture clears the old Snapshot
and its association. Capture failure never commits a partial pair.

Pause checks current capture capability and request/quota before entering
`pausing`, then completes the online Proxy handshake,
captures the runtime and atomically commits the exact RunID's source and paused
state. Both capture kinds start an independent Checkpoint Holder and establish
whole-group readability. Memory capture additionally completes durable Split.
Both verify actual detach, then wait for
the old parent to stop/join metrics, read its final usage and acknowledge logical
retirement. R0 independently cleans its VM, unit, process and generation directory;
H0 keeps only its own service and frozen content. Both paths detach the exact
network, attempt selective checkpoint cleanup and clear normal RunDir ownership
before publishing paused. Content reader guards defer garbage collection without
delaying R0 cleanup. H0 localizes content independently, and its quota is settled
only after both H0 and R0 have ended.

Remaining RunID/port/RunDir means runtime cleanup is pending. Exact CASes clear
only successfully released ownership; failures block new Resume/Wake/Exec
ownership and retry at admission or startup. BaseDir/checkpoint remains. A managed
capture's committed record drives recovery forward even if the command response
is lost. An aborted or missing capture record still requires a separate runtime check.
No failed capture publishes a partial
S/E pair or silently changes a memory snapshot into a disk-only source.

<a id="local-disk-checkpoints"></a>

### Local disk Checkpoints

Every actual managed business sandbox start, including cold/memory restore, restart and a task assigned
to an idle runner, passes `--enable-checkpoint`. Writable DIFF files remain under
`<BaseRoot>/sandboxes/<SandboxID>/checkpoint/diffs`; RunDir cleanup does not remove
them. The existing BaseRoot and PathID determine this directory, without a separate
tenant option. Build stages use single-layer writable disks without this flag ([Build execution](node-build.md#execution-and-publication)).

Each actual named capture generates a fresh UUID v7 shared by the root and all
writable data disks. UUID generation failure stops before starting the capture
command. Repeated requests that do not capture again create no new version.
`checkpoint.mode` selects the delivery format of newly generated files. Existing payloads retain their actual carrier. New named memory checkpoints use a shared cumulative DIFF. They accept and ignore merge_ref=false, while drop_caches keeps its meaning. E records fixed disk versions in
`checkpoint.json`; the ordinary disk payload is not copied during this capture.

All managed Pause/Capture invokes `sandbox-ctl checkpoint create`, with memory selecting `--snapshot=true|false`. The request's `Checkpoint` flag controls long-term registration only. There is no exit-78 retry through ordinary capture or old-binary negotiation: deploy matching SDK, sandbox-ctl and node-ctl together. Running owners, Builders and holders hand over through existing retirement/recovery flows; replacing an executable does not complete that handover.

The node forwards configured mode uniformly for promote, Builder checkpoint publication and Workspace publication; the artifact layer decides whether each payload is new. Existing memory file carriers keep their creation format; new versioned memory is materialized according to publication policy. An E materialized alongside it independently uses the current mode. E/S can each be tarstream or Bundle. Manifest Store keeps native Manifests/Chunks; `checkpoint.remote.manifest` continues to select the ImageClass Store/Bundle policy.

Task-local Open, Clone and Validate preserve the Checkpoint layout. Its root and
data disks already contain active data even when the ordinary active-base field
is empty, so preparation does not inject a blank disk. Ordinary direct EROFS inputs
still need their writable upper. Resume passes the committed source unchanged:
sandboxer may reopen the original DIFF when directory, disk identity, capacity,
base and latest active version match. Older versions, changed active contents or
another directory require materialization. Source artifacts resolve relative to
their actual carrier, independently of the target RunDir/BaseDir.

This removes historical disk-payload copying from named local capture; it does
not make the complete Pause or Resume constant-time. Drain, memory capture and
business cleanup still contribute. DIFF reopening performs required initial
checks and queries presence on first access, so evaluate guest readiness and the
first working set together with Open time. Retained versions can increase space
and shared-write cost; ordinary active-DIFF export still traverses its index.
Storage-layer measurements alone are not platform pause/resume measurements.

Background garbage collection can continue after the checkpoint name disappears. Check the allocated bytes of the DIFF files to confirm disk space reclamation.

<a id="managed-checkpoint-history-and-selective-cleanup"></a>

### Managed checkpoint history and selective cleanup

Named memory checkpoints always merge eligible local history into cumulative DIFF
versions. Omitted, true and false merge_ref are accepted; false is normalized before
conflict, reference-budget and working-set checks. Completed versions retain shared
pages directly, so obsolete names can release overwritten blocks after readers exit.
A pending successor protects its whole predecessor until all disk and memory members
complete. Legacy working-set and multi-layer inputs remain readable; ordinary Builder
snapshots keep their existing merge policy. Only the newest S supplies execution state
and sandbox_ref.

The prefix belongs to the current sandbox's canonical `BaseDir/checkpoint`.
Selection uses complete source bindings and physical Bundle membership before
comparing paths. A named location or external template is a boundary even if its
files are on this host, including a mapping to the same pathname. The boundary
and remaining lower refs preserve their order. Local tarstream, Bundle, and mixed
carriers follow the same rules. Ordinary copied writable disk captures absorb their eligible
same-device local prefix, independently of the memory flag; immutable EROFS bases
remain separate from ext4 uppers. Data and opaque Zero override lower layers;
Hole falls through. Historical reads use host artifact streams, never the guest
memfd, and therefore do not enlarge the captured working set.

History is composed before guest freeze and streamed into the final sink. It
uses `fetch.NewLayered` and sparse runs without a full-image buffer or intermediate
image copy. Local output reuses dependencies already owned by that checkpoint through their
physical selectors. Bundle output keeps its existing member-copy publication path. New history has a new content
identity; the old source remains valid through sink commit/close and database
commit. Failed capture or database commit cannot authorize old-file deletion.

After a managed Pause commits its exact S/E pair (or E-only root), the lifecycle
owner fences the old runner and all readers/writers, then invokes selective
cleanup. Generic FileSink output, arbitrary `--output`, independent
`snapshot --resume`, and shared build inputs confer no cleanup rights. The
sandboxer artifact library interprets the keep set; conductor supplies ownership,
paths, the committed pair, and the existing lifecycle fences through the
short-lived `node-ctl checkpoint-cleanup` tool. Portable Export continues to use
its stored pair without reading artifacts. No token, public result, base format,
or persistent cleanup schema changes.

The keep set unions current and explicitly retained S/E roots, their memory-history carriers, and disk,
upper and immutable-base carriers, including reused files. A historical S's old
E is not a disk dependency. Any needed Bundle member retains its whole physical
carrier. Source/location binding precedes basename comparison. Selection reads
only bounded current metadata and Bundle indexes, not old candidate payloads or
full-image digests; Snapshot CPU/state bodies are not needed by this operation.
Any keep-plan or reader-close error prevents all deletions. Kernel/runtime basename
identities bind host-supplied boot files and are not checkpoint payload edges.

Only direct entries in the verified exclusive checkpoint directory are eligible:
64 lowercase hexadecimal digest/key names with `.snapshot`, `.sandbox`,
`.overlay`, `.image`, or `.bundle` must be regular files; capture partials must
exactly match `<producer-SandboxID>.<kind>.<uint32-decimal>.partial` (including
`bundle`, no leading zeros except `0`); fixed `<sid>.snapshot`/`<sid>.sandbox`
aliases and `.<sid>.<role>.<32-lowercase-hex>.tmp` must be symlinks with the
producer's basename target convention. SandboxID is not PathID or StableID.
Unknown names, other SIDs, prefix collisions, malformed lookalikes, directories,
and unexpected symlinks remain untouched. Incomplete partial contents need no
validation. A fixed alias is current only when it names the corresponding committed
S or E carrier. An E-only root retires its old S alias even when E retains the
same Bundle. Snapshot capture commits the S alias only; its E identity comes from
the stored pair, without requiring an E alias. Cleanup unlinks recognized aliases themselves and never follows
symlinks or recursively removes the directory; directory-fd operations keep
unlink confined if paths race.

Managed checkpoint cleanup requires a canonical physical `paths.base_root`:
its checkpoint path and all ancestors must contain no symbolic links. Configure
the resolved directory itself rather than a symlink alias. This is an existing
cleanup precondition; a successful Pause does not imply path validation happened
at node startup. Published artifact retention and deletion remain the caller's
responsibility, separate from owned checkpoint cleanup.

A committed Pause remains successful if cleanup fails. A memory-reader pin makes
the SDK return `artifact.ErrCheckpointMemoryReadersBusy` before modifying aliases
or deleting anything. For ordinary cleanup, `node-ctl checkpoint-cleanup` maps only
this result, with successful storage close, to its internal deferred exit code 80.
The owner defers garbage collection and finishes ordinary paused cleanup without
waiting for the memory save. After exact R0 cleanup and runner fencing, the
run-end worker releases old run ownership and schedules the existing SID
paused-cleanup worker. Holder completion independently permits content collection. The current paused row owns the remaining BaseDir GC work,
including when RunDir is empty and after restart. Reader/source-fence contention
and I/O failures keep this worker retrying; they do not retain RAM accounting or
recreate runtime ownership. Each attempt selects the current source under the SID
lifecycle lock. A running successor is skipped, and a paused successor is checked
against its own current source rather than the retired run's selection.

For other failures during ordinary paused cleanup, the last durable RunDir ownership marker remains until
checkpoint cleanup and ordinary paused cleanup succeed. The existing worker
retries with a freshly loaded current source under the SID lifecycle lock,
including after restart. Active or detached exports keep
their read fence; cleanup never waits for an export while holding the lock it
needs. Resume/Wake/Exec obey the existing pending-cleanup admission contract.
Missing candidates count as finished; permission, I/O, and identity errors retain
retry ownership. Inspection and hard deletion do not accept deferred collection as
permission to delete. Ordinary Kill and terminal BuildBaseDir deletion retain their
existing finalizers. Shared/external artifacts are never reclaimed by this step.

<a id="releasing-disk-versions-after-resume"></a>

### Releasing disk versions after Resume

Running disk-version release is separate from the paused artifact-file cleanup
above. Successful running admission, actual export completion and startup adoption
request a shared release check. It reloads current state and exact runtime/path
ownership, and only a running sandbox without a terminal execution result or a
source operation still using its checkpoint may release versions. Starting,
failed resume rolled back to paused, and an unresumed `keepSource` retain them.

The check uses sandboxer's complete List result and shared SDK CheckpointVersions graph validation,
excludes the complete ResumeSource version set and retained checkpoint IDs, and deletes
the remaining exact `{DiffID, ID}` references. Partial or uncertain Delete retries keep the same set;
a different runtime cannot inherit that selection. If List explicitly reports
`checkpoint_unsupported`, the current check ends successfully without Delete or
retry. This does not cache capability by SID: an independent later or concurrent
trigger still starts another check. Other List errors, incomplete lists and all
Delete errors are logged and retried
with bounded calls and backoff, without rolling back a successful launch or
publication. This does not run `checkpoint-cleanup`, remove the DIFF directory or
delete memory dependencies. Delete makes old versions reclaimable; physical space
returns through sandboxer's subsequent GC rather than synchronously. A retained
`ResumeSource` and all versions it needs remain available for failed Resume rollback
and terminal retention. A graph validation error prevents version deletion.

<a id="resume"></a>

## Resume admission, Connect and Wake

Connect accepts a bounded strict JSON object with timeout and optional bool/null memory. Omitted/null maps to ResumeAuto, true to ResumeMemory, false to ResumeCold:

| Paused source | Request | LaunchMode | sandbox-ctl |
|---|---|---|---|
| S | Omitted/null/auto | memory | run --restore S |
| S | true/memory | memory | run --restore S |
| S | false/cold | cold | Resolve S's sandbox_ref, then run --from E |
| E | Omitted/null/auto | cold | run --from E |
| E | false/cold | cold | run --from E |
| E | true/memory | Conflict | 409 memory unavailable |

Running Connect remains idempotent; false does not restart it. A starting resume accepts omitted/null by joining the current attempt. An explicit matching mode joins; mismatch returns 409 without changing durable choice. Router/route-link/Registry/node-link retain pointer presence.

BeginResume(id, deadline, LaunchMode, RunDir, EnvdUDS, CiUDS) requires fully cleaned runner/network/RunDir ownership and atomically writes starting, mode and new canonical RunDir/UDS. CommitStartingRunning/RollbackStartingPaused/RollbackStartingDead clear mode. For an existing local S, a failed cold attempt returns to the original paused S, allowing later memory selection. Conductor restart reconstructs an accepted starting resume from source plus durable mode, so lost cache cannot turn S+cold into memory restore.

Cold launch from E uses the target node's configured kernel and runtime, preserves the source workload/disk graph and derives a new C0 with those boot identities. Selecting cold from an existing S uses its paired E without rewriting S or requiring an E-only export. Memory restore retains the original C0, needs a runtime with the required digest type and value, and does not require an external kernel file.

If Connect must import a missing target, its memory selector also chooses the imported durable source: false stores E-only before cold launch. A later launch failure leaves paused E. For subsequent paused resumes, auto remains cold and true returns 409 until a new S is captured. This differs from one cold attempt on an existing local paused S. Import never rewrites the original token or deletes its S/E artifacts; see [Import selection](#import-selection).

Ordinary Proxy ingress and native exec activation call OnWake with ResumeTriggerWake; ExecSession uses ResumeTriggerExecSession. Public Route/Exec trigger constants remain extension contracts, although conductor no longer owns those data adapters. All these entries request ResumeAuto: S→memory, E→cold. SHM carries neither source kind nor cold gate. An authenticated first E request stays parked until cold launch, running route and successful backend dial. E/S kind selects the restore source; it does not disable traffic-triggered Wake. `autoResume=false` is not a supported traffic policy.

<a id="export-import-command"></a>

## `node-ctl export-sandbox` / `import-sandbox`

Use the sandbox owner's `E2B_API_KEY` with the [node export endpoint](node-api.md#sandbox-export). The following `node-ctl` commands reach the same export and import endpoints over the local control socket.

```
node-ctl export-sandbox <sid> [--checkpoint ID] [--to-template] [--keep-source] [--json] [--timeout D] [--socket S]
node-ctl import-sandbox <token> [--memory=true|false] [--socket S]
```

<a id="export-source-retention"></a>

### Export source and retention

`export-sandbox` prints one opaque `kmt1.` migration token by default. Add `--to-template` to print a persistent `sbx` or `snp` TemplateID. Choose the source first. Both outputs follow the same retention rules.

| Source and options | After publication and source finalization | If publication fails before source finalization |
|---|---|---|
| Current paused source, omit `--keep-source` | The parent sandbox's deletion is durably accepted. Physical cleanup can finish later. | Export leaves the original resume source in place without accepting deletion. |
| Current paused source, pass `--keep-source` | The parent stays paused with its original resume source and local checkpoint. | The original resume source remains available. |
| Named `--checkpoint ID` | Only this checkpoint is consumed. The parent sandbox remains and can already have resumed before export. | The checkpoint remains available for retry and the parent is retained. Supplying `--keep-source` with an ID is rejected. |

- `--timeout` bounds the complete export request (default `20m`, positive Go duration). Publication materializes disk contents and can exceed short administrative deadlines. A timeout cancels this client request; it is not proof that an already accepted server operation rolled back. Check the source/result before retrying.
- When exporting the current paused source, Resume remains allowed during local-artifact upload. If Resume wins first, KMT Export cancels upload and returns 409, whereas Template Export continues and returns templateID. Both abandon the source finalizer without updating/deleting source or local artifact.
- `import-sandbox <token>` defaults to source NodeSandboxID, inserts a paused row without overwriting and prints SID; an existing target, including a source still in `deleting`, returns 409. Reusing the same node-local ID requires cleanup to finish; import does not wait for it. API body may choose another node-local `sandboxID`, retaining logical authentication identity and service credentials. A subsequent Connect accepts asynchronous resume.
- Omit `--memory` to preserve the token's source. `--memory=false` permanently imports only E, including from an S token; `--memory=true` requires S. The client sends the field only when explicitly specified. The [Import selection table](#import-selection) defines compatibility and failure behavior; using this option requires a server that supports it.

`--json` prints the complete successful Export API response. Default output remains
one `result` line (token or template ID); quiet publication progress never enters
stdout. Invalid/trailing JSON, polluted stdout, missing result or roots, wrong
root role, unsafe local refs and incoherent template/root pairs fail explicitly.
The client also checks response read errors. No empty credential is printed as
success. The full response contract is documented in [Publication, templates and migration](#publication-and-migration).

<a id="publication-and-migration"></a>

## Publication, templates and migration

Both local E/S use:

```text
sandbox-ctl publish --json --quiet --manifest-config <cfg> [--to-ref-location <name>=<uri>] <artifact>
```

The publication adapter consumes and validates the JSON report while preserving ResumeSource kind. Without a named parent, it publishes to Manifest Store. With checkpoint.remote.ref_location_parent, name is the entity id — the sandbox StableID for E/S publication, the BuildID for build publication (see reflocation.PublicationName) — and URI is `<parent>/<sha256(name)[0:2]>/<sha256(name)[2:4]>/<name>`. Tarstream results are located sandbox/snapshot refs using digest or hmac identity; Bundle results use manifest root selectors. Manifest config is supplied even for named publication because exact Bundle publication validates its Manifest graph. Bundle→Store verifies recorded admission, physical digest and salt domain and commits root last.

For a local disk Checkpoint source, sandboxer materializes the fixed versions into
ordinary portable disk artifacts and removes `checkpoint.json` from the published
E. The original local source is unchanged. Publish before moving the result to
another node or rolling back to a reader that does not understand Checkpoint E;
copying its metadata alone does not transfer the local DIFF contents.

The name itself is the directory key: every publication of one logical entity — retries, process restarts, re-exports after an import changed the target id, cluster generations — converges on one directory where content-addressed `<digest>.<role>` files accumulate as versions and same-content files are deduplicated by the publisher. Two SHA-256 fan-out levels limit entries. Callers track portable refs, TemplateIDs and migration tokens and own the retention and deletion policies for published artifacts. Publication age alone does not establish that an artifact is no longer referenced. The project provides references and their changes; external retention and deletion are outside node lifecycle. Conductor/tasks share deterministic internal/reflocation resolution; the location name is self-sufficient without side tables.

The authenticated `POST /sandboxes/{id}/export` request remains
`{"toTemplate":false,"keepSource":true}`. Its successful response preserves the
existing `result` field and includes the corresponding [publication report](node-api.md#export-results).
A complete Sandbox report is:

```json
{"result":"kmt1.…","refs":true,"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

A complete Snapshot report also includes its memory reference set:

```json
{"result":"kmt1.…","refs":true,"snapshotRef":"manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","snapshotRefs":["manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":["manifest://cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"]}
```

For `toTemplate:true`, only the meaning of `result` changes to the corresponding
`sbx`/`snp` TemplateID. Snapshot always returns the E actually referenced by final
S, including a selected located Bundle member. The publication adapter parses
one strict `sandbox-ctl publish --json` document and checks expected S/E role,
portable final roots, required final E, complete applicable reference sets,
sorted unique removals and safe file
basenames **before** source finalization. It never treats diagnostic stderr as a
successful result. Builder checkpoint publication consumes the same contract.
The Core method returns one `types.ExportResult`; HTTP and `node-ctl --json`
use the same shape, while default CLI output remains one result string. New
fields affect older strict consumers. Deploy sandboxer and orchestrator from
the matching source set when adopting the new internal CLI contract.

With `refs:true`, `snapshotRefs` contains final S and its memory parents, and
`sandboxRefs` contains final E plus all immutable root/data/Workspace disk
layers. Sets are sorted and unique; each includes its corresponding root.
`removedRefs` is mandatory and uses `[]` for a known empty difference. The
examples above have no retained parents. Completeness describes metadata, not
a fresh accessibility check of retained artifacts.

Only exact legacy S/E reports without `refs` are accepted under the old field
rules, then normalized to `refs:false` with their old `removedRefs` discarded.
Explicit false reports must omit every plural set and `removedRefs`, including
empty/null arrays. Duplicate/unknown keys, null `refs`, incomplete sets and
trailing output fail. Local capture and all sandbox-ctl snapshot outputs keep
their existing contract.

Local publication returns S1/E1 in both report and token; keep-source retains
S0/E0 in SQLite and the cache. Capture and its producer result are specified in
[Capture and Pause](#capture-and-pause).

**Upgrading the paired-source schema:** stop the old conductor and drain or retire its managed
sandboxes, preserving any artifacts and records you need before proceeding.
The operator must explicitly clear the old local sandbox database before
starting this version; there is no ALTER, migration, backfill or dual-read path
for the pair schema. The process rejects the old schema and never deletes user
data to upgrade it. Deploy the matching sandboxer/orchestrator versions and
recreate local records. Old migration tokens without the required `resumeSandboxRef` field, including
Snapshot tokens missing E, are invalid; discard stale tokens and re-export from a
complete paired record.
Do not use an old token or an S metadata read to reconstruct a durable pair.

An already portable source is not republished and returns `refs:false`, omitting
`snapshotRefs`, `sandboxRefs`, `diskRefs` and `removedRefs`. A
portable Snapshot returns the exact S/E pair already stored in SQLite. Export
does not open artifacts, configure storage, inspect metadata or start a metadata
subprocess, even when both artifacts are offline. An incomplete paused pair is
invalid and is never repaired by reading S. Normal, keep-source, move and
accepted detached-template returns use the same report completeness rules.
Resume/preemption, ownership checks, lifecycle cancellation, idempotence and
concurrency retain the ordering below.

Consumers register ownership from complete sets. For `refs:false`, retain any
existing complete registration with the same immutable identity and storage
scope; do not replace it with an empty graph or infer removal candidates.
Keeping only the root file cannot protect unknown parents, so an unknown graph
must not participate as an empty branch in deletion decisions.

Removals describe the old known topology minus retained final references, not
field rewrite events or deletion commands. They include local roots and internal
refs that actually leave; shared refs retained elsewhere in the final topology
are excluded. With skip verification, replaced old refs are leaves even if
readable; explicit native lower lists remain known. No new payload scan, digest
or staging file is introduced by JSON reporting. All unlocated public file refs
are basenames with their existing `@digest`, `@hmac` or `@manifest` identity;
named locations keep their legal representation. Full source scope is used for
comparison before projection. The caller supplies the checkpoint directory
externally; the response contains no path/context/identifier/field-mapping
objects. A leaving Bundle selector does not imply deleting its physical carrier.
`keepSource` retains the original source and checkpoint despite reported removals.
The report itself triggers no artifact deletion or GC. A move uses the sandbox-owned cleanup described below.

TemplateID is `<profile>-<kind>-<base64url(canonical-portable-ref)>`:

```text
img: manifest ref,or located .image/.bundle
sbx: manifest ref,or located .sandbox/.bundle
snp: manifest ref,or located .snapshot/.bundle
```

Paused E promotes to sbx, S to snp; E is not rejected for lacking memory. Build Snapshot also yields snp, publishing through the same sandbox-ctl publish rather than a special Snapshot-only publisher.

The authenticated KMT V1 payload carries optional `autoReset` when true. Import restores this policy. Existing tokens omit it and import with the default false. An older strict reader rejects tokens carrying the new field.

KMT V1 directly contains resumeSourceKind, resumeSourceRef, resumeSandboxRef and autoPauseMemory. Snapshot requires its exact associated E in resumeSandboxRef; E-only requires that field to be empty. Missing fields, duplicate/unknown JSON and invalid combinations are rejected, including old Snapshot tokens without E. Import authenticates the original token and compares target expectations against its original S/E pair before selecting the new durable source. Destination retrieves tenant roots from the trusted local allowlist and verifies fingerprints/profile. It atomically inserts the selected source, deadline, portable env/metadata and existing ServiceSecret/Envd/Traffic/Forward credentials. Token contains no raw tenant roots, host paths, MMDS secret values, cluster group/route key or generation.

Export admission completes outstanding paused cleanup before registering the
attempt or starting publication. A private source-operation lock outside the
checkpoint directory is shared by capture, cleanup, export, disk-version release
and terminal resource removal. Publisher, capture CLI and `checkpoint-cleanup`
inherit its descriptor, so conductor cancellation or exit does not release their
protection before the actual child exits. The lock file stays with BaseDir until
terminal directory removal; it must not be independently unlinked or replaced.
Contention is retried outside the SID lifecycle lock with current state and paths.
An already clean source can resume while publication runs, but release and
terminal deletion wait for source use to finish. Cancellation alone is not proof
of completion. Normal completion, confirmed runtime disappearance and explicit
deletion share the source-protected resource cleanup; retained dead history and
execution results keep their existing business meaning.

Direct cooperative helpers (publication, workspace storage, build host tools,
capture/reset and checkpoint inspection/cleanup) share a cancellation policy:
SIGTERM first, then SIGKILL after a five-second internal grace period, and always
wait for actual child exit. The operation context and existing commit protocols
remain authoritative. This fallback is not a measured cleanup guarantee. Short
admission checks retain their own deadlines; proxy workers, guest exec and
VM/service runners retain their independent lifecycle protocols.

Canceling publication sends SIGTERM to `sandbox-ctl publish` so it can remove
temporary materialization and its current incomplete target file before exiting.
Export/source ownership remains held until the child exits. After the shared helper policy's five-second grace period,
an unresponsive publisher is killed; forced termination can still leave files.
Already committed shared artifacts are not rolled back. This cancellation path
also applies to request cancellation and conductor lifecycle shutdown.

Publish does not hold a long lifecycle lock. After validating the result, Export
checks the complete original S/E pair, source instance and export attempt under
the per-SID lifecycle lock. Resume winning `BeginResume` cancels KMT export with
409; template publication can finish detached and return its ID without source
cleanup. If Export wins finalization, `keepSource` preserves the original
ResumeSource and its necessary checkpoint artifacts after admission has completed
pending paused cleanup and durably cleared that ownership. Publication finalization
does not rewrite the retained source. A later move from that
retained source uses the same deletion path as any other move.

Without `keepSource`, Export validates local path ownership and calls the normal
lock-held delete acceptance entry. Success means a valid token/template result
and a durable `deleting` row; it may precede physical cleanup. The source is
removed from the runtime cache, and a non-routable deleting management Upsert is
published before Export returns. Full snapshots retain it until hard deletion. The existing finalizer fences the runner, releases the
network, removes RunDir and BaseDir (including all owned checkpoint files), then
hard-deletes the row and emits the terminal observer notification. This applies
to local and portable S/E sources alike, including portable sources with stale
local checkpoints. Published/shared output is outside source cleanup ownership;
remote/located artifacts are never deleted by this finalizer.

Failure to persist delete acceptance returns an error and leaves the paused
source, its S/E pair and checkpoint intact. After acceptance, directory or
hard-delete failure retains `deleting` ownership and the valid export result;
it never restores paused state. The worker retries independently of the HTTP
request. Shutdown leaves unfinished ownership in the same row for startup
reconciliation. Request/lifecycle cancellation can stop Export before it wins
finalization; after that point a bounded `context.WithoutCancel` critical section
finishes acceptance. Same-ID Create/import keeps the existing 409 conflict until
cleanup hard-deletes the source row; clients may retry after completion or import
under a different node-local ID.

Standalone import defaults to source NodeSandboxID; an explicit target changes only local ID while retaining StableID/service credentials. Atomic insert-only conflicts with 409. Connect can synchronously import a missing target from X-Kuasar-Migration-Token; existing targets ignore it. Paused routes project only kind-independent artifact_location local/remote for trusted migration consumers. Proxy does not inspect artifact kind; migration tokens are sensitive Sandbox credentials and never route-broadcast.

<a id="snapshot-runtime-compatibility"></a>

### Selecting a compatible runtime for a Snapshot template

SNP templates use the existing `<profile>-<kind>-<base64url(ref)>` encoding.
A snapshot reference may end with `@runtime:<basename>:digest:<64-lowercase-hex>`.
Registry matches that name and digest against the Node's advertised
[runtime inventory](cluster.md#cluster-selection-diagnostics). IMG and SBX have no such declaration.
Legacy SNP references without a declaration skip this filter and still undergo the
Node's runtime checks at restore. Parsers reject malformed declarations.

Capture returns an annotated reference in the `snapshot --json` result when the
C0 runtime basename is representable. Otherwise it preserves the unannotated
reference and C0 runtime identity. Build, publication, export and restore carry
the full reference. The base reference is limited to 256 bytes, the basename to
255 and the declaration suffix to 336. The complete reference can reach 592 bytes
and the encoded TemplateID can reach 799 bytes.

Upgrade readers before enabling producers that emit annotated references. To
advertise different filenames, extend the default `cluster.runtime_bundle.glob`
of `["*.bundle"]` with patterns such as `"*.bundle-*"` or `"*.erofs"`. The Node
inspects matching Bundles before advertising them. Single-node execution and
restore-time digest validation are independent of these discovery patterns.

<a id="import-selection"></a>

### Import selection and runtime compatibility

`POST /sandboxes/import` accepts optional `memory: boolean|null` alongside `token` and optional `sandboxID`. Import creates paused state; it does not start a VM:

| Authenticated token source | Import memory | New durable source | Subsequent resume |
|---|---|---|---|
| S + paired E | Omitted/null or true | Original S + E, after runtime admission | Auto/true restores memory; false cold-starts |
| S + paired E | false | E-only, using the token's paired E | Auto/false cold-starts; true returns 409 |
| E-only | Omitted/null or false | Original E-only | Auto/false cold-starts |
| E-only | true | No row inserted; 409 memory unavailable | No resume accepted |

E-only selection changes only the new row's ResumeSource. It does not create a replacement snapshot, modify the token or delete/rewrite the original S/E. Authentication and expectations still apply to the complete original pair. E-only Import does not open artifacts or check target boot files; successful import does not establish that E is readable or cold-bootable. Those checks belong to the later launch.

The platform adds runtime admission at exactly two entries: fresh Create from an snp template, inside its existing asynchronous tenant preparation; and Import selecting S, synchronously before insertion. Import uses a short-lived tenant helper to read S and its paired E metadata and check the runtime identity actually required by that source. It does not restore memory, scan the disk graph or allocate a sandbox runner. For Import, a definite runtime mismatch returns 409; metadata, access, I/O and cancellation failures remain check errors. Existing local Connect/Resume/Wake add no platform precheck; sandboxer still validates the runtime at actual memory restore.

Import selecting S uses an internal four-second admission context, or the caller's earlier deadline, for the metadata/helper check and passes it to insertion. Normal helper output drains within that context; cancellation closes the parent pipe endpoints, with a separate 250 ms bound on process cancellation cleanup. The existing same-sandbox lifecycle fence does not support cancellation, so waiting for that lock can exceed the admission budget. Import checks the context again after acquiring it and rejects an expired insertion. A failed or timed-out metadata check inserts no row. The budget is therefore not a hard deadline for the entire Import request, a user option or sandbox TTL; fresh snp Create keeps its existing task deadline. These checks do not add component-aware scheduling.

The token remains KMT V1. `RuntimeDigest` still means the whole-file SHA-256 of the node's default runtime when the token is minted, but Import no longer compares it with the target default file. Minting a migration token during Export therefore still needs that default runtime file and retains its hashing cost. Old receivers can parse V1 but retain their old compatibility rules. Upgrade the receiving Conductor and matching tools before relying on Import memory selection: older HTTP handlers can silently ignore the unknown `memory:false` field.

Running means runtime readiness and mandatory e2b /init, not application-port health. Generic backend health/dial retry is separate work. Cluster Create/Connect reuse node primitives. Secrets-only CONNECT import remains standalone-only; node-link carries no MMDS route-value plaintext.

<a id="reset-and-retention"></a>

## Termination, Reset and retained data

Create accepts `autoReset: boolean` (default false). It is immutable parent state, preserved across
subsequent runs and projected by Get/List; pre-upgrade objects also default to false. `deadAt` is
optional and marks the current first durable terminal commit. `executionResult` retains the original
known result; unknown exits remain absent, never synthetic exit code zero. `autoResetError` records
only automatic preparation failure, separately from that result. `endAt` remains the run deadline.

Normal/abnormal termination, fresh Create failure and confirmed missing runs fence the exact runner,
release network/reservations and unneeded RunDir, retain the parent/current disks/dependencies/original
ResumeSource/user checkpoints, then commit dead. Creating E is not a prerequisite for terminal cleanup.
Normal Pause owns its exit. Failed Resume returns to its original paused source. Accepted Delete/Kill
continues deletion without autoReset; delayed old-run events cannot clean or overwrite a new run.

Before guest access, shared sandboxer startup persists portable C0, actual complete disk graph and
source binding, root/named disk-to-active-DIFF identities and dependencies in BaseDir/checkpoint,
bound to parent instance and RunID. Every run refreshes that binding, including DIFF reuse. The SDK
retains local materialized lowers; callers that did not opt into retention keep temporary cleanup.

`POST /sandboxes/{id}/reset` uses existing authentication/ownership. It returns 204 only after E-only
paused is committed; repeat E-only paused returns 204. Memory-bearing paused, starting, running,
pausing and deleting return 409; foreign/missing parents return 404. Unavailable/incomplete current
disks fail with 422 and retain dead. Reset never substitutes an empty disk, template, old checkpoint
or previous run description, and never waits for an exited runtime to initialize storage. Request
cancellation stops waiting, not an accepted Reset operation. Retries join the same durable operation
ID until success or a definitive failure has committed.

The parent persists one Reset operation ID per automatic terminal opportunity in the same dead
transaction. For ordinary disks the worker uses the shared SDK through `sandbox-ctl reset --checkpoint-dir ...
--sandbox-id ... --instance-id ... --run-id ... --operation-id ... --json`. Under exclusive source
ownership it validates every disk's identity/capacity/readiness/dependencies, fixes all versions with
one operation identity, validates/replays partial output and creates standard Sandbox E. Only an
exact parent/terminal/operation commit publishes E-only ResumeSource and paused. Outputs always
belong to the parent; Reset neither consumes a user checkpoint nor occupies its long-term quota.
The configured sandbox-ctl must come from the declared sandboxer dependency version.

Reset can replace the current disks while a retained checkpoint is published. Both manual
and automatic Reset preserve that checkpoint, its frozen publication and its readers. A
repeated Reset on a disk-only paused sandbox still succeeds. Expiry cannot dispose of a
protected parent. Withdrawing a version stops new admissions. If the version is then
deleted with a reader still present, the last reader's departure triggers cleanup against
the current paused root and the remaining retained versions.

For a Live root or disk the tenant's workspace storage helper opens the checkpoint's private
bindings and calls the same SDK. After fencing the terminated run, Reset compares each pending
attach with the slot in the recovered E. An empty slot drops the intent. A matching disk keeps
its dependencies. A different source or capacity fails Reset. The resolved plan and E become
visible together, without sending another descriptor or contacting a replacement runner.

When the first run exits before its running commit, a successful Reset ends first-launch
validation. Connect follows the recovered E and its remaining Live dependencies, including
the private disk-only binding if selected. Expiry of a superseded source does not block
a fully local restart. A fresh Create that fails before receiving a RunID retires only its
new private receivers. Existing bindings and shared receivers remain available.

Manual requests join pending automatic work. Definitive failure durably marks failed and keeps original
deadAt/result/data; automatic operations also record autoResetError. Duplicates, scans and restart never automatically retry
it. A later manual request may create a new operation. Unknown interruption resumes the same operation,
including after partial multi-disk capture or E creation. Recovery recognizes an already committed
paused result. Success clears deadAt/current result/automatic error. Only a new run ending grants a new
automatic opportunity. Reset launches no VM; subsequent Connect/Wake cold-starts the same SandboxID
with a new RunID. Explicit memory restore from E-only fails; failed cold Resume retains E-only paused.

Reset columns are an additive SQLite upgrade: immutable instance_id, auto_reset=false, dead_run_id,
dead_token and reset_id/state/automatic/error plus auto_reset_error. Existing retained dead rows get
an identity token but no retroactive automatic operation. Missing current disks fail clearly; their
parents can still be deleted or expire. In running state dead_run_id may first record a confirmed end
before cleanup without fabricating executionResult. The same transaction/CAS boundaries and inherited
source lock protect Reset, checkpoint export, deletion and TTL across conductor process restart.

This retains the existing guest FLUSH/capture durability contract. It adds no cross-node storage
recovery, automatic VM restart loop, paused TTL, run archive or remote artifact ownership.

<a id="network-and-egress"></a>

## Select the network and outbound egress

Prepare the native egress and DNS path described in the [Connector networking
guide](https://github.com/kuasar-sandbox/connector/blob/main/docs/egress.md#deployment-and-ownership),
then match the workload's logical network to that deployment. API/Proxy ingress
can work while guest outbound access is still unconfigured.

| Input | Meaning | Where to set it |
|---|---|---|
| `transit_gateway_ip` | Reachable underlay IPv4 address of the egress/transit gateway | Create or Build Register network namespace; inherited from Sandbox E/S when present |
| `transit_geneve_vni` | Connector Area VNI, for example `7` | The same request namespace; must match the egress Area |
| `transit_geneve_opts` | Ordered array of outbound GENEVE options | Create or Build Register network namespace. Omit to inherit, use `[]` to clear, or supply a replacement list. |
| `inner_ip` / `nexthop` | Guest NIC CIDR and its default-route next hop | Request network namespace or node's per-profile `sandbox.network.e2b` / `.bare` defaults |
| `dns` | Resolver addresses written into guest configuration | Request network namespace or `sandbox.network.dns`; the chosen path must actually reach these resolvers |

The gateway underlay address is not the guest `nexthop`, and Area VNI is not a
guest subnet or an API port. Conductor's `sandbox.network` schema has no
`transit_gateway_ip` or `transit_geneve_vni` default fields. Connector does not
infer Area 7 from the deployed egress attachment. An omitted/zero VNI is not a
request for that Area.

For a deployment whose egress Area is 7, the request header is:

```http
X-Kuasar-Sandbox-Network: {"transit_gateway_ip":"192.0.2.10","transit_geneve_vni":7}
```

Replace `192.0.2.10` with the real egress underlay address before use. An SDK can
send the same object as a JSON string in existing Create metadata:

```json
{
  "templateID": "<canonical-template-id>",
  "metadata": {
    "kuasar-sandbox.network": "{\"transit_gateway_ip\":\"192.0.2.10\",\"transit_geneve_vni\":7}"
  }
}
```

For a Build, choose this input at **registration**. Trigger cannot change it;
it accepts the identical Network header as an equality assertion for SDKs that
reuse headers. The separate-call [Build recipe](node-build.md#client-workflow) accepts `KUASAR_NETWORK_JSON`
for that purpose. A Sandbox E/S template carries its logical network with E;
explicit current fields override inherited artifact fields. Image artifacts do
not carry those Sandbox defaults, so supply the network again when creating
from an Image. Existing captured state does not acquire a new network policy
because an operator edits a node example file.

Validate guest DNS and an intended outbound destination from the actual
workload, then inspect Connector counters when the path fails. For inbound
commands/files, use [Proxy/client diagnosis](node-proxy.md#connect-a-client).
Do not patch a guest's Envd address or use a client-side HTTP proxy to compensate
for a missing transit/Area match.

**Per-sandbox GENEVE options.** If the gateway expects extra metadata, add
`transit_geneve_opts` to the same network object. For example, send two options
to the Area 7 gateway with this header:

```http
X-Kuasar-Sandbox-Network: {"transit_gateway_ip":"192.0.2.10","transit_geneve_vni":7,"transit_geneve_opts":["0102:02:0000002a","0102:03:1122334455667788"]}
```

- Each string encodes one hexadecimal `CLASS:TYPE:DATA` option. DATA must be a
  multiple of 4 bytes and can be empty (`0102:02:`). Order and duplicates are
  preserved. The 64-byte limit includes each 4-byte option header. A TLV locator
  uses 8 bytes, leaving 56. Connector checks locator conflicts and MTU at attach.
- To keep the inherited gateway and VNI but remove its options, send
  `{"transit_geneve_opts":[]}`. The list applies when a port is allocated.
  Restoring a snapshot or resuming a paused sandbox leaves the source metadata
  intact. An active port cannot be updated in place.
- Connector sends these options only on outbound packets to the gateway.
  They can persist in ordinary network metadata. Keep secrets out of them.
  Before using this field, upgrade all Orchestrator readers and ensure Connector
  supports GENEVE options. Without requested or inherited options, the attach
  request is unchanged.

<a id="request-configuration"></a>

## Sandbox configuration propagation

Each instance receives configuration through reserved e2b metadata namespaces `kuasar-sandbox.<ns>`, each encoded as a JSON object string, without SDK/API changes. These typed tenant-facing schemas define the permitted subset and are rendered into sandboxer configuration; conductor does not blindly import a complete runtime YAML as tenant policy.

| Namespace | Destination |
|---|---|
| resource | Strict partial patch for capacity, allocatable, startup, DiffCOW cache limits and cold-start discard policy ([resource schema](node-resource.md#request-resources)) |
| traffic | Host-only explicit per-Sandbox max_inflight total/forward/e2b:envd/e2b:code-interpreter/exec; never guest configuration |
| network | hostname/nexthop to guest; inner_ip/transit_* to vswitch Attach; dns to resolv.conf |
| launch | `systemd: off/auto/runtime/provided` for both profiles; bare also accepts its existing exec/args/env/workdir/restart/user/stop_signal/plugin/cgroup_control fields. E2B accepts only the `systemd` key. New E2B definitions and temporary build steps use `SIGTERM` for `envd` regardless of the image’s `StopSignal`. Existing Sandbox and Snapshot launches retain their saved settings. See [Guest systemd launch](node.md#guest-systemd-launch). |
| init / mounts / files | Typed init[]/mounts[]/files[] forwarding |
| metadata | Runtime SANDBOX_CONFIG metadata, e.g. e2b.start_cmd |
| restore | Current host prefetch policy: optional, explicit off/memory only |
| credentials | Create-time ServiceSecret and Envd/Traffic overrides, separated from ordinary metadata and never guest config |
| checkpoint | Host-only Create input: merge_ref/drop_caches true/false/null set Pause defaults; max_checkpoints sets the retained-checkpoint quota (positive integer/null, default 1). The quota becomes typed Sandbox state; only snapshot defaults remain in metadata. Neither enters runtime YAML/snapshot.cfg |
| workspace | Portable data-disk names and mounts; create selectors are private. See [Workspace storage](#workspace-storage). |
| mmds | Portable exact routes plus request-scoped initial secrets; split before persistence so metadata retains routes only |

Field definitions follow their capability: [resource patches and precedence](node-resource.md#request-resources), [traffic limits](node-proxy.md#request-traffic), [MMDS](node-proxy.md#request-mmds), [credential overrides](node-proxy.md#request-credentials), and [cluster system context](cluster.md#node-system-context). This section defines shared input assembly, restore and checkpoint policy.

<a id="request-restore"></a>

### Restore policy input

Equivalent per-Sandbox prefetch inputs are:

```http
X-Kuasar-Sandbox-Restore: {"prefetch":"memory"}
```

```json
{"metadata":{"kuasar-sandbox.restore":"{\"prefetch\":\"memory\"}"}}
```

Restore accepts only a strict JSON object; unknown fields, nonstring prefetch or invalid enum fails before lifecycle side effects. Omission defaults off; Header overrides metadata in that request. Orchestrator does not decide local/remote, single/multiple layers or backend capability. It renders explicit memory unchanged; sandboxer executes or skips it.

<a id="request-checkpoint"></a>

### Checkpoint policy input

Create accepts checkpoint policy through either of these equivalent Header or metadata forms:

```http
X-Kuasar-Sandbox-Checkpoint: {"merge_ref":true,"drop_caches":false,"max_checkpoints":3}
```

```json
{"metadata":{"kuasar-sandbox.checkpoint":"{\"merge_ref\":true,\"drop_caches\":false,\"max_checkpoints\":3}"}}
```

| Field | Accepted value | Scope |
|---|---|---|
| `merge_ref` | `true`, `false` or `null` | Create sets the Sandbox snapshot default; Pause/Build may supply capture policy |
| `drop_caches` | `true`, `false` or `null` | Create sets the Sandbox snapshot default; Pause/Build may supply capture policy |
| `max_checkpoints` | Positive integer or `null` | Create-only retained-checkpoint quota; defaults to 1 when unset after merging |

Both sources must be strict JSON objects. Unknown or duplicate fields, wrong types, nonpositive quotas, or trailing/second values return 400; a valid Header cannot hide invalid metadata. Header values override metadata by field. Null or absence inherits the lower value. The old Create top-level body field `max_checkpoints` is rejected with 400, including false or null values.

Create extracts the merged quota into typed Sandbox state before admission. Only `merge_ref`/`drop_caches` remain in checkpoint metadata; if both are null/absent, that namespace is removed even when a quota was supplied. Source templates do not supply this policy. The quota does not enter E/S artifacts or migration tokens.

Pause and Build checkpoint inputs still accept only `merge_ref`/`drop_caches`; supplying `max_checkpoints` there returns 400 even when null. `memory` is not a checkpoint namespace field. Build capture rules are defined in [Request-scoped Builder input](node-build.md#request-scoped-builder-input). Local/Bundle use identical parsing, precedence and side-effect boundaries.

<a id="configuration-rendering"></a>

### Configuration resolution and persistence

The complete request-scoped `kuasar-sandbox.builder` input and target rules are in [Builder input](node-build.md#request-scoped-builder-input). The rules below continue to govern shared Sandbox configuration.

- **Rendering:** cold images use a pure resolver to create complete ResourcesConfig before Attach/Assign. Artifact launch resolves capacity from the task summary in the sole launch worker; conductor never opens the snapshot. Renderer installs the canonical object without reinterpreting fields. YAML has no control.cgroup_path; run-sandbox injects the trusted cgroup-FD capability at child Start. Dynamic controller comes only from resolved resource_listen.SocketIdentity; node injects watermark_high.ratio and leaves sensor absent. Boot/tapfd/resolved network and allowed tenant fields follow the config-socket handoff.
- **Two injection surfaces:** e2b metadata and X-Kuasar-Sandbox-* Headers normalize at the API edge. Resource/traffic use leaf precedence; MMDS/checkpoint use the special merge rules above; remaining namespaces generally use whole-object Header precedence. Create runtime inputs use sandboxes.metadata_json. The shared parser, target admission and Build persistence rules are defined completely in [Request-scoped Builder input](node-build.md#request-scoped-builder-input). Cluster Sandbox ownership uses separate system context ([Cluster integration (node-link)](cluster.md#node-attachment)).
- **Precedence:** resources follow the fixed leaf chain; remaining inputs follow their declared namespace rules across node/group/current Create. Canonical TemplateID Create never reads builds.metadata_json. Build resources and final Sandbox resources are independent, without mutual defaults/comparisons/derivation. Trigger cpuCount/memoryMB only assert immutable Build resources.
- **Capacity:** img Create uses request/group/node defaults. sbx/snp Create, paused resume and migration take portable E capacity as authority. Synchronous acceptance checks patch structure only; after runner preparation, explicit matching capacity is an assertion, while any differing leaf causes asynchronous resource_resolve failure. Unreadable capacity fails rather than falling back. Runner is already assigned, but networking/YAML/controller reservation/VM side effects have not begun; the runner delegation cgroup may already exist. Initial restore reservation exactly equals sandboxer's BudgetAtSnapshot derived from captured CH target/current; startup headroom and partial grants do not apply.
- **Network travels with E:** cold rendering records logical network in SANDBOX_CONFIG.metadata[kuasar-sandbox.network], which enters E's sandbox.runtime.cfg. S refers to E; snapshot.cfg itself contains no metadata. Artifact tasks strictly parse/validate it and submit typed bounded network summaries, never raw metadata to conductor. Explicit current fields win over inherited artifact fields. Build template network projection is in [Request-scoped Builder input](node-build.md#request-scoped-builder-input). MigrationToken also carries metadata. Other runtime namespaces apply at cold start or are captured in memory; host restore/checkpoint policies stay separate.
- **Host policy stays outside artifacts/templates:** restore/checkpoint originate in the Create request. The checkpoint quota is extracted into typed Sandbox state; its remaining metadata contains snapshot defaults only. Image cold boot does not render these policies into runtime YAML. snp Create, later resume and migration rerender restore policy when restoring S. Host Pause reads the snapshot defaults; neither they nor the quota enter SANDBOX_CONFIG/snapshot.cfg. Connect/resume offers no temporary override.
- **Persistence:** sandboxes.metadata_json holds launch input. Build metadata/builder JSON are retention-bounded execution records, never a second template authority.

<a id="node-defaults"></a>

## Node lifecycle defaults

These fields belong to Conductor configuration. Shared loading, path and environment rules are defined in [node operation](node.md#conductor-configuration).

| Field | Default | Meaning |
|---|---|---|
| `sandbox.timeout_sec` | `300` | Default sandbox TTL in seconds |
| `sandbox.dead_ttl` | `24h` | Positive Go duration retaining a dead parent and all its owned data, from its first durable dead commit ([Termination, Reset and retained data](#reset-and-retention)) |
| `sandbox.network.switch` | `sw0` | Vswitch name |
| `sandbox.network.hostname` | `sandbox` | Guest sethostname and `/etc/hosts` entry ([Guest profiles: envd and the toolchain](node.md#guest-runtime)) |
| `sandbox.network.dns` | `[169.254.169.253]` | Guest `/etc/resolv.conf` nameserver; deployment must route it to actual DNS |
| `sandbox.network.e2b` / `.bare` | `169.254.0.21/30` + `169.254.0.22` / `169.254.1.1/31` + `169.254.1.0` | Per-profile `{inner_ip,nexthop}` reused inside guests; floating IP uniquely identifies a sandbox. e2b's /30 and gateway support envd port forwarding |
| `checkpoint.mode` | `local` | Delivery format for new files from whole-sandbox and Workspace publication and ordinary Builder template snapshots. Choose `local` for tarstream or `bundle` for Manifest Bundle. E and S inherit existing carriers independently. Store and ImageClass policies stay unchanged. |
| `checkpoint.merge_ref` / `.drop_caches` | Unset | Managed memory Pause passes explicit true/false to `sandbox-ctl checkpoint create --snapshot=true`. Omitted or YAML `null` uses the sandboxer default. Disk-only Pause uses `--snapshot=false` and omits memory policy flags. |
| `checkpoint.remote.ref_location_parent` | Empty | Optional absolute hostless file URI. Named-location parent for Build checkpoint graphs, export-sandbox and workspace export; also resolves located Build image Bundles and workspace layers. Does not change Pause mode |
| `checkpoint.remote.manifest` | `false` | False sends image-class outputs to Manifest Store. True instead materializes single-root Manifest Bundles at the required named parent; it does not change checkpoint mode or checkpoint-class policy ([Target-aware execution and publication](node-build.md#execution-and-publication)) |

<a id="state-and-ownership"></a>

## Lifecycle and state machine

`ResumeSource` retains `Kind` and `Ref`. A Snapshot also requires `SandboxRef`,
the exact E selected by S; an E-only source holds E in `Ref` and leaves
`SandboxRef` empty. The complete pair is one atomic durable identity in SQLite,
cache, lifecycle CAS comparisons, restart recovery and encrypted migration tokens,
not a best-effort cache. `removedRefs` belongs only to operation reports and is
never persisted in SQLite or tokens.

An image is a read-only filesystem root. E contains portable sandbox.runtime.cfg and disk state, without guest memory. S holds memory and references authoritative E through snapshot.cfg.sandbox_ref. S always has real memory state; its config does not represent E with a memory toggle. Template mapping is:

```text
img -> LaunchImage  -> sandbox-ctl run
sbx -> LaunchCold   -> sandbox-ctl run --from <E>
snp -> LaunchMemory -> sandbox-ctl run --restore <S>
```

The state machine is:

```text
Create(img|sbx|snp) --> starting --success--> running
                         +--fresh failure--> dead

running --Proxy ACK--> pausing --capture + commit--> paused(source=E|S)
paused --Resume(auto|memory|cold)--> starting(launch_mode=cold|memory)
                                      +--success--> running
                                      +--failure--> paused(original E|S)

running --termination + cleanup--> dead --Reset + commit--> paused(source=E)
Import --source selection + insert--> paused(source=E|S)

running|starting|paused|dead --Kill/Delete acceptance--> deleting
deleting --finalizer success--> absent
(dead retention expiry also requests deletion)
```

Starting is durable and spans admission, artifact preparation, resources/network, pool assignment, runtime readiness and mandatory e2b /init. Fresh Create stores image/cold/memory launch_mode. Paused resume stores cold/memory in the same atomic paused→starting update. Running/paused/deleting/dead clear launch_mode. Running may retain latest ResumeSource to track local artifact ownership; a successful Pause atomically replaces it.

Create/Connect/Wake/route activation/native exec/exec-session/migration import share one SID launch group. Under its lifecycle lock, admission rereads durable state, authorizes, resolves mode and performs Store CAS, then creates/joins an attempt. Attempt mode only caches durable launch_mode. Kill/Delete exact-CAS into deleting under that lock, retaining RunID/unit/port/RunDir/BaseDir/artifact ownership, cancels attempt, excludes it from the runtime cache and publishes deleting in live/full management projections. Business-route withdrawal is not proof of cleanup.

After durable acceptance, finalizer waits for late launch ownership to finish, then stops/resets exact unit with inactive readback, detaches inside allocation fence, full-owner-CAS clears network tuple, removes RunDir and BaseDir and exactly hard-deletes. Only successful durable network clear releases the detached-port fence. Later directory/row failures retain path/runner ownership without blocking new Attach. Hard-delete publishes terminal Extension/object observation and the final route Delete. Failures retain unfinished ownership and retry in-process or after startup. Fresh Create's route-applied barrier precedes resource launch; failed acceptance cleans runtime ownership while retaining formed data, then exactly commits dead with automatic responsibility and publishes its management projection.

CommitPaused atomically stores state/source. RunID, port and RunDir clear individually after exact runtime retirement or Stop/Reset fencing, Detach, selective checkpoint cleanup and ordinary RunDir removal. Only the explicit memory-reader busy result permits deferring collection while this runtime cleanup completes. RunDir CAS also clears its envd/CI UDS paths. Other failures retain remaining retry fields. Fully cleaned paused state retains BaseDir with checkpoint data and its source-operation lock, plus the source. Resume/Wake/Exec finish cleanup backlog before taking a new runtime owner and atomically restore canonical RunDir/UDS on paused→starting. Runtime cleanup never removes paused BaseDir; explicit Delete removes it and then the row.

When `resource_listen` is enabled, local admission uses the selected resource pool's
source-independent [effective-zone matrix](node-resource.md#rawzone-and-effective-zone).
Green/yellow admit Create and ordinary Resume; red admits ordinary Resume;
critical retains eligibility for current resource-paused recovery. Snapshot
template Create is still Create. All paths classify the final resolved operation,
and accepted starting work retains its asynchronous identity if the zone changes.

Resource pressure invokes the existing full memory Pause, including native exec
quiesce and cleanup. It records `resource-pressure`, the current recovery
obligation, a version, and the continuous-running start time in the existing
SQLite row. The single recovery worker and real Proxy Wake share launch
singleflight. Actual running commit clears the obligation and resets the running
interval; runner creation or snapshot opening does not. Cleanup ownership and
resource Release remain separate facts.

For an authenticated resource-paused sandbox, default memory Pause atomically
adopts its retained source as ordinary explicit paused state after the Hook and
its full-record CAS check. IDs/source/cleanup do not change, and there is no new
capture or VM start. This cancels resource auto-recovery and unused holds, and
publishes the changed reason even though state remains paused. Explicit capture
options or filesystem-only Pause return 400 because compatibility with a new
capture action cannot be certified. Ordinary repeated Pause and starting retain
409. Adoption survives restart; later real Wake uses ordinary eligibility, while
the legitimate saved snapshot retains its complete-budget recovery capability.
It creates no permanent user-paused lock and cannot restore killed exec children
or replay requests already delivered to the old VM. See
[resource lifecycle](node-resource.md#resource-pause-recovery-and-explicit-adoption)
for Q, critical exit, storage and accounting rules.

<a id="task-local-preparation"></a>

## Task-local preparation and three configuration types

Preparation may discover Capacity after the first worker is assigned. If the
resource-pool decision changes, Conductor stops that preparation-only worker
before clearing its assignment, prepares again on a replacement and verifies
matching summaries before publishing final launch configuration. No VM starts
on the old preparation-only worker. [Resource pools](node-resource.md#pool-lifecycle-and-pressure)
own placement, durable recovery intent and capacity accounting.

Artifact launch runs internal/taskartifact inside its tenant task. ArtifactPrepareSpec v5 includes RunID, source kind/ref, its already accepted E if present, durable mode, manifest config, location parent, relative directory, max refs and absolute deadline. With its MANIFEST_KEY, the task uses sandboxer's real readers to open/decrypt artifacts; conductor does not.

```text
E + cold   -> open E, parse sandbox.runtime.cfg, compute disk closure, prepared=E
S + memory -> open S, open S.sandbox_ref E, compute memory+disk closure, prepared=S
S + cold   -> open S, resolve/open S.sandbox_ref E, compute disk closure, prepared=E
E + memory -> reject during request mode admission; invalid task spec fails before VM launch
```

For remote Manifest S+cold, selected source is manifest://E. Local tarstream resolves relative content-identified E refs. Bundle preparation preserves the reader's actual current/sibling carrier and E selector, or its remote Manifest fallback; it never assumes E is in the S carrier. PreparedSource for runtime argv, ref-location URIs, carrier/Bundle binding and full config remain task-local. The summary additionally returns the exact root S/E identities. Network metadata is strictly decoded there, rejecting unknown/duplicate/malformed fields. Only the paired root identity, typed network, capacity, disk topology, required-ref count and resolution_digest reach conductor. Digest covers RunID, the complete root pair, launch mode, selected source, closure, locations, carrier binding and capacity/network summary. An external S-only template is an initial preparation input while the durable source is empty; it is not a valid paused source. The existing tenant task read resolves E, and the exact starting worker commits S/E together with running state. Failure leaves the initial source unaccepted; restart does not recover an incomplete pair. Preparation cannot replace E in an imported or persisted pair. Same RunID/digest replay returns the same result; conflicting replay fails. taskrun appends --from E or --restore S only from local PreparedSource.

Runtime uses three explicit DTOs:

- ImageColdConfig for run --config may contain image root/diff template, launch/env/files, mounts/init/plugin, resources/network/metadata.
- SandboxHostConfig for run --from E --config includes only ApplyFromRules host/instance fields: actual kernel/runtime bindings, optional node-selected cmdline, active diff, resource controller/host policy, network provider/identity, timeouts, allowed persistent overrides, ephemeral_files and launch.ephemeral_env. It cannot declare immutable root/data graph. Every cold launch can select cmdline alongside the target kernel: absent inherits E, an explicit string (including empty) replaces the extras in the new C0. Paused E or S+cold keeps E's workload configuration without replaying old row launch/env/files; only fresh KindSbx Create deliberately applies current workload overrides.
- SnapshotHostConfig for run --restore S --config renders the allowed runtime candidate, active diff, controller/allocatable, network provider/identity, restore policy and timeouts. The renderer clears and omits the kernel binding because S already contains the running guest kernel. The type omits launch/files/ephemeral files/init/plugin/mounts/metadata/cmdline/disk graph.

Node-generated hosts/resolv.conf use ephemeral_files during cold launch, not portable C0; memory restore does not reinject them. Persistent env/files follow deliberate C0 overrides; ephemeral input affects this cold invocation only. Rendered YAML must pass LoadMergedWithPresence and the corresponding ApplyFromRules/ApplyRestoreRules, retaining E's data-disk name/order/mount authority.

<a id="application-startup-policy"></a>

## Application startup policy

Node-local `sandbox.timeouts.app_start` is an optional SDK post-ACK overall
deadline. Omission, empty and `0` add no deadline; positive durations opt into a
bound, and negative/invalid values are errors. Existing clone, bootstrap,
workorder and Builder rendering carry this host policy; portable E/S artifacts
never do. Socket deadlines, API/Proxy waits, assignment budgets, running TTL and
Builder total/step/readiness deadlines retain their existing responsibilities.

Ordinary accepted launches follow the attempt owner through prepare, readiness
and /init, without the former implicit 60-second limit. Sandbox bootstrap version
9 retains zero/omitted `absolute_deadline_unix_nano`; positive means an explicit
absolute cutoff and negative is invalid. Version 7 additionally requires fresh snp
tasks to honor runtime admission. Version 9 also requires complete-source
Launch projection and final-image product environment projection. Deploy matching
Conductor and sandbox runner versions; earlier bootstraps are rejected.
Shared prepare summary stays version 5. Builder uses version 9 for the same
systemd/product environment contract while retaining version 8 diffstore QoS;
its positive work deadline/reporting reserve, the cluster protocol and KMT V1
retain their existing behavior.

Manifest opens reuse Sandboxer's `OpenManifestStream`/readretry with the original
scoped fetcher, Bundle identity and caller context. Builder benefits within its
own work deadline; file carriers keep their existing recovery boundary.
Store/Cache Get/GetShard remain single attempts. Recovery never replays
Prepare/Create/Resume or allocates another runner/network.

Upgrade conductor and idle node-ctl runners together. Reconcile stops each old
orphan's exact unit and confirms inactive before pool refill; failure reports the
RunID/unit and prevents startup. A new pool only accepts RunIDs it created.
Generated units retain the resolved node-ctl executable; self-managed unit
operators must install the compatible binary at their ExecStart path. Running
VMs are not replaced. Conductor restart continuation of all starting attempts
is outside this contract.

New initial Launch requires Guest `initial_launch_state_v1` before apply.
Rebuild runtime Bundle with matching sandbox-init, including prewarmed Guests
intended for a new Launch. Host upgrade cannot replace init inside an existing
snapshot. Ordinary restore retains restore semantics and does not consume an old
token as a new startup fact. Initial notification and verified Pong confirm the
same token; PID presence or reachability alone cannot confirm success.

An unavailable dependency can retain a `starting` runner, network and directories
indefinitely. Inspect existing state, launch phases, accepted duration and exact
RunID; running TTL does not reap starting. Kill/Delete, owner cancellation, real
runner/VM exit, permanent read errors, readiness EOF/malformed wire and /init
non-204 remain terminal. Cleanup stops the exact runner, confirms inactive, then
detaches/removes resources. Positive app_start or explicit PingFatal policy opts
into bounded termination; default PingFatalThreshold stays zero. See the
[conductor example](../deploy/conductor.example.yaml).
