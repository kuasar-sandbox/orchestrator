[English](node-api.md) | [简体中文](node-api_zh.md)

# Node HTTP API reference

Use a node's Conductor API address (`E2B_API_URL`) for these requests. Supply the tenant's `X-API-KEY` header. The health check is public. Group operations and exec-session creation require the explicit `X-API-KEY` header. Other authenticated routes also accept the same key as `Authorization: Bearer <key>`. Operations on an existing sandbox use its node-local Sandbox ID.

[Sandbox lifecycle](#sandbox-api) · [Export a sandbox](#sandbox-export) · [Live Export](#live-export) · [Workspaces](#workspace-api) · [Export one workspace](#workspace-export) · [Export result formats](#export-results) · [Template builds](#build-api) · [Groups](#groups) · [Stats and metrics](#observations) · [Traffic hold](#traffic-hold) · [Exec sessions](#exec-session) · [Health](#health)

For guest commands and file transfers, use the [Proxy data endpoint](node-proxy.md#connect-a-client). For a deployment with a cluster Router, see its [supported inputs and routing rules](cluster.md#request-inputs).

<a id="sandbox-api"></a>

## Sandboxes and checkpoints

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Create | `POST /sandboxes` | Specify `templateID` and use an admitted tenant credential. Optional inputs include `timeout`, `envVars`, `metadata` and [configuration headers](sandbox-lifecycle.md#request-configuration). | **201** with the Sandbox ID and profile-specific access tokens. The node has accepted the sandbox in `starting`. Guest startup continues asynchronously. |
| Get | `GET /sandboxes/{id}` | Supply the node-local Sandbox ID. | **200** with the sandbox state, metadata, timestamps and available execution result. |
| List | `GET /v2/sandboxes` | Optional query parameters are `state`, `limit` and `nextToken`. By default the node lists running, pausing and paused sandboxes owned by the tenant. | **200** with an array. Pass the `x-next-token` response header as `nextToken` to read the next page. |
| Connect or resume | `POST /sandboxes/{id}/connect` | Optional `timeout` in seconds. Omit `memory` for automatic selection, use `true` to require a memory snapshot or `false` for a cold boot. | **200** with the sandbox connection details. For a paused sandbox the node commits the resume before responding. The guest may still be starting. |
| Pause or retain a checkpoint | `POST /sandboxes/{id}/pause` | Memory is captured by default. Use `{"memory":false}` for disk only. Set `checkpoint:true` to retain a separately addressable capture. For conditional Pause use `ifIdle:true`, optionally with an RFC 3339 `ifIdleSince` timestamp. | **204** on ordinary Pause, **200** with `checkpointID` when a checkpoint is retained. Save the ID to export or delete that checkpoint. A busy sandbox returns **409** on conditional Pause. |
| Set timeout | `POST /sandboxes/{id}/timeout` | Body `{"timeout":seconds}`, an integer from 0 to 9223372036. | **204** after updating the deadline. Zero sets it to the current time. |
| Reset | `POST /sandboxes/{id}/reset` | Supply the ID of a dead sandbox with recoverable current disks. | **204** once the node commits a disk-only paused sandbox. Repeating Reset on that state also returns **204**. |
| Delete sandbox | `DELETE /sandboxes/{id}` | Supply the ID of the sandbox to remove with its owned local data. | **204** when deletion is durably accepted. The ID becomes available after physical cleanup. |
| List retained checkpoints | `GET /sandboxes/{id}/checkpoints` | Supply the owner’s Sandbox ID, in any lifecycle state. | **200** with `{"checkpoints":[{"checkpointID":"…","memory":true}]}`; no captures returns `{"checkpoints":[]}`. Missing or foreign sandbox returns **404**. |
| Delete retained checkpoint | `DELETE /sandboxes/{id}/checkpoints/{checkpointID}` | Use the retained ID returned by Pause. | **204** releases that checkpoint’s quota. The parent sandbox remains. Physical cleanup accounts for files still in use. |
| Import sandbox | `POST /sandboxes/import` | Supply `{"token":"kmt1.…"}` using admitted matching tenant credentials. Optional `sandboxID` selects an unused target ID. Optional `memory` selects the [import mode](sandbox-lifecycle.md#import-selection). | **200** with `sandboxID`. Import creates a paused sandbox. Use Connect when it should run. |

After Pause, Connect briefly waits for the previous runtime to retire. Concurrent requests can join the same resume. If retirement is still pending, Connect returns **503** and you can retry. A **200** response confirms admission. Wait for guest readiness before sending commands.

Repeating Pause on an already paused sandbox returns **409** with `{"code":409,"message":"already paused"}`. Connect without a migration token returns **404** with `{"code":404,"message":"not found"}` for a missing sandbox. Wait for the sandbox to leave `starting` before calling Pause. That conflict still returns **409** with a message only.

### Recover a checkpoint ID after an uncertain Pause result

If `Pause(checkpoint=true)` fails or its response is lost, it may already have committed a retained checkpoint. Query the durable list before retrying or cleaning up:

```sh
curl --fail-with-body "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/checkpoints" \
  -H "X-API-KEY: ${E2B_API_KEY}"
# Select a checkpoint that the application no longer needs, then:
curl --fail-with-body -X DELETE \
  "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/checkpoints/${CHECKPOINT_ID}" \
  -H "X-API-KEY: ${E2B_API_KEY}"
```

The list contains only committed, unconsumed retained captures, ordered by `checkpointID`. `memory:true` identifies a memory snapshot with its paired disk state; `false` identifies a disk-only capture. Ordinary Pause sources are excluded. Listing reads metadata only: it neither resumes the sandbox nor waits for Export or physical cleanup. Captures remain visible after Resume and service restart until consumed or deleted with their parent. When Live is enabled or publications remain, deleting the parent hides unpublished siblings. Draining publications retain their original `deletingAt`. With Live disabled and no publications, the ordinary metadata list remains available until physical cleanup. Artifact paths and holder details are not exposed.

A list is a view at query time. If Pause is still executing, an empty result does not prove it will not commit later; check sandbox state and query again after it settles. A concurrent Export/Delete can consume a listed ID, so a subsequent Delete may return **404**. Multiple callers must coordinate which captures they own; a failed Pause does not make every listed checkpoint disposable. Deletion releases quota; files still needed by Resume or readers can remain until safe cleanup. Through a cluster Router, use the stable Sandbox ID and the usual Group, RouteKey and API-key headers; the request goes to the node’s control API without waking the guest.

<a id="sandbox-export"></a>

### Export a whole sandbox

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Export sandbox | `POST /sandboxes/{id}/export` | Export the current paused source or select a retained `checkpointID`. Optional `toTemplate` and `keepSource` default to `false`. | **200** with a publication report. Its `result` is a `kmt1.` migration token, or a persistent TemplateID when `toTemplate:true`. The report includes `sandboxRef` and, for a memory snapshot, `snapshotRef`. |

To keep the current paused sandbox and obtain a migration token, use its owner’s API key and node-local ID:

```sh
curl --fail-with-body -X POST "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/export" \
  -H "X-API-KEY: ${E2B_API_KEY}" -H 'Content-Type: application/json' \
  -d '{"keepSource":true}'
```

If the paused runtime is still retiring, export briefly waits before publication and rechecks the source. Resume can interrupt this wait. If retirement remains pending after the retries, the node returns **503** without publishing or consuming the source.

When ordinary export finishes on the current paused source with `keepSource:false`, the node accepts deletion of that sandbox. When `checkpointID` is supplied, success consumes only that checkpoint and preserves its parent, including a parent that has resumed. Combining `checkpointID` with `keepSource:true` returns **400**. See [export result formats](#export-results), [source retention and concurrent Resume](sandbox-lifecycle.md#export-source-retention) and the [response fields](sandbox-lifecycle.md#publication-and-migration).

<a id="live-export"></a>
### Start directly from a retained checkpoint

Live Export lets a target read the frozen version on demand while receiving its own copy in the background. Signing a result uploads no new artifacts to shared storage. Use ordinary export if the source must be taken offline immediately after signing.

For memory restore, use a low-latency link. When a guest touches a page that is still served by the source, it can block on a network round trip. Repeated faults can delay the first guest handshake or cause it to time out. Measure from Import through the first successful guest command. Prefer ordinary export on slow links. If you only need disk state, set `memory:false` on Import to boot without the saved process state.

Call `POST /sandboxes/{id}/pause` with `{"checkpoint":true}`. Get the `checkpointID` from the response or `GET /sandboxes/{id}/checkpoints`. All three commands share the frozen content, admission deadline and connection limit of that sandbox and checkpoint. The parent can resume independently.

```sh
node-ctl export-sandbox "$sid" --live --checkpoint "$cid" --ttl 30m --max-sessions 4 --json
node-ctl export-sandbox "$sid" --live --checkpoint "$cid" --to-template --json
node-ctl workspace export "$sid" --name project --live --checkpoint "$cid" --json
```

For a whole sandbox use `POST /sandboxes/{id}/export` with `{"checkpointID":"…","live":true,"keepSource":true,"ttl":"30m","maxSessions":4}`. Add `toTemplate:true` for a template. Live retains the checkpoint if `keepSource` is omitted and rejects explicit false with **400**. Send true explicitly so an older server ignoring `live` cannot consume the checkpoint. For a single disk use `POST /sandboxes/{id}/workspaces/export?name=project` with `{"checkpointID":"…","live":true}`. Verify `live:true`, `refs:true` and nonempty `liveRefs` before handing off `result`.

| Result | How to consume it on the target |
| --- | --- |
| `kmt1.…` | Supply `token` to `POST /sandboxes/import`. Import saves a paused sandbox. First Connect contacts the source. Set `memory:false` to receive only the disk view. |
| `<profile>-snp-L1.…` or `<profile>-sbx-L1.…` | Pass as `templateID` to Create. Each invocation creates an independent sandbox. |
| `kwt1.…` | Use `disk.migrationToken` for a new disk or Attach to an empty slot. The destination name may differ. |

Omit `ttl` initially for indefinite admission. On renewal, omitting it keeps the deadline. A positive Go duration in whole milliseconds can only extend it. Existing credentials keep their original deadline. Before first launch, repeat explicit Import for the same `sandboxID`, source and restore mode to refresh a credential. Signing consumes no slots. One connection covers the whole sandbox and its included disks. Separately imported disks each use one connection. Lower the per-checkpoint ceiling on first publication with `maxSessions`. Changing it during an active publication returns **409**. A full source rejects new connections with **503**.

You can renew or withdraw an existing publication while a Workspace export uploads the same checkpoint. A concurrent change to that publication can return **409**. Refresh its state before retrying.

Adding an empty Workspace slot to a Live SBX leaves existing disks on their original Live bindings. The new descriptor does not require downloading the other disks first. Attach reconciles any pending bind for the requested slot only.

When a sandbox created from a Live template publishes its own checkpoint, the template ID in a whole-sandbox token selects the new publisher and frozen version. It matches an explicit Live template issued from the same publication and deadline.

To restore disks only, you can also set `memory:false` on the first Connect. If this attempt rolls back to `paused` before guest readiness, a default Connect can still restore the original memory while the publication is valid. A refused connection, an outer handshake timeout before handoff (including a publisher closing without sending a status), or local credential expiry before dialing leaves the import available in `paused` for retry or refresh. Until the first successful launch, `liveLocalized` stays `false` even if an ordinary export has filled the receiver. Thereafter it covers the current checkpoint and separately attached disks. Check it again after adding a Live disk.

An ordinary export of one workspace from a newly imported Live sandbox uses at most one source session. It retrieves the sandbox descriptor and the selected disk layers, skipping memory and other workspaces. A different reader occupying the last slot still causes **503**.

**Taking the source offline.** Start or attach every intended consumer. Withdraw with `node-ctl withdraw-live "$sid" --checkpoint "$cid"` or `DELETE /sandboxes/{id}/checkpoints/{checkpointID}/live`. Withdrawal and expiry stop new connections only. Check `liveLocalized:true` on each target's `GET /sandboxes/{id}`, then verify that `liveStarting` and `liveSessions` in the source checkpoint list are both zero. An absent field or zero sessions alone cannot establish completion. Ordinary remote parents still depend on their original storage. `liveState`, `liveExpiresAt` and `liveMaxSessions` describe publication state, finite expiry and the limit. Deleting an open checkpoint or its parent returns **409**. Deletion after withdrawal can mark a row `deleting` until the last reader releases it.

Install the local default runtime by atomic replacement. For disk-only Live tokens the node reuses the file digest only while it can watch the local inode for changes. If the watch is unavailable, issuance hashes the file each time.

**Deployment.** Install compatible V2 readers and Sandboxer on all targets first. Drain old Live dependencies before upgrading the reference format. Only standalone publishers need a listener. Use a controlled encrypted network and an `advertised_addr` reachable from targets. The outer handshake authenticates with APISecret and the inner protocol with the Manifest key. Conductor installs `sandbox-live-publish@.service` and runs an independent systemd instance per admitted connection. The generated unit uses `/bin/sh` to reserve descriptors 3 and 4 with `/dev/null` before starting `node-ctl`. With `units.install=false`, use the same `ExecStart` line from the generated template. Both exec transitions preserve the systemd main PID. The outer timeout covers connection setup and handoff only. Both listening and ordinary V2 issuance are independently disabled by default.

```yaml
checkpoint:
  migration_v2: true
  live_listen:
    enabled: true
    addr: "0.0.0.0:19090"
    advertised_addr: "node-a.internal:19090"
    max_handshakes: 10
    handshake_timeout: "5s"
    max_sessions: 64
    max_sessions_per_checkpoint: 10
```

<a id="workspace-api"></a>

## Workspace disks

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| List workspaces | `GET /sandboxes/{id}/workspaces` | Supply the owner’s Sandbox ID. The sandbox must be running or paused; other lifecycle states or unavailable disk state return **503**. | **200** with a `workspaces` array containing each disk’s `name`, `mounts`, `state` (`unattached`, `attaching` or `attached`) and optional `sizeBytes` (disk capacity in bytes). |
| Attach a disk | `POST /sandboxes/{id}/workspaces/attach` | Supply one `name` query parameter identifying an empty slot on a running sandbox. Use `{"disk":{}}` for the default disk, a DiskV1 under `disk`, or `{"disk":{"migrationToken":"kwt1.…"}}`. | **204** once the disk is attached. The guest mounts it when the configured path is accessed. |

Example response:

```json
{
  "workspaces": [
    {"name":"project","mounts":[{"path":"/data","subpath":"src"}],"state":"attached","sizeBytes":8589934592}
  ]
}
```

`sizeBytes` is the disk capacity, not filesystem used/free space, allocated blocks, host-side active data or shared-storage snapshot usage. Those usage measurements are not exposed by this endpoint. For Guest-side filesystem occupancy, use [native usage](observability.md#workspace-filesystem-usage); it reports managed filesystems by disk order, not by Workspace name. Per-Workspace host active diffstore bytes and shared-storage snapshot-layer bytes are not exposed. The `node-ctl workspace list` `BYTES` column reports the same capacity.

<a id="workspace-export"></a>

### Export one workspace disk

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Export workspace | `POST /sandboxes/{id}/workspaces/export` | Supply one `name` query parameter. Send `{}` for the current paused disk or `{"checkpointID":"…"}` to read a retained disk by its captured name, even after resume. | **200** with the `kwt1.` disk migration token in `result` and a complete reference report (`refs:true`, `diskRefs`, `removedRefs`). The export preserves the source sandbox and its checkpoint. |

For a workspace named `project`, flush application writes and pause the source sandbox before exporting:

```sh
curl --fail-with-body -X POST "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/workspaces/export?name=project" \
  -H "X-API-KEY: ${E2B_API_KEY}" -H 'Content-Type: application/json' \
  -d '{}'
```

A missing or repeated `name` returns **400**. Exporting a declared workspace while its sandbox is running returns **409**.

The token covers the whole disk, including directories outside the guest mounts. Use it as `disk.migrationToken` to attach that disk to an empty slot on another sandbox of the same tenant. See [disk token and reference fields](#workspace-migration-token) and [workspace declaration, attachment and export](sandbox-lifecycle.md#workspace-storage).

<a id="export-results"></a>

## Export results and artifact references

Both export endpoints return a JSON object. Save the complete `result` string and pass it unchanged to the receiving API. Disk and memory contents stay in the published artifacts, which the receiving node must be able to read.

| What you want to do | Result to save | How to use it |
| --- | --- | --- |
| Move a sandbox and preserve its identity | [Sandbox migration token](#sandbox-migration-token) (`kmt1.…`) | Send `{"token":"<result>"}` to `POST /sandboxes/import`. The sandbox is imported paused. |
| Create another sandbox from the exported state | [Persistent TemplateID](#export-template-id), returned with `toTemplate:true` | Send `{"templateID":"<result>"}` to `POST /sandboxes`. Create assigns the new instance its own identity and lifecycle. |
| Give another sandbox one workspace disk | [Disk migration token](#workspace-migration-token) (`kwt1.…`) | Send `{"disk":{"migrationToken":"<result>"}}` to `POST /sandboxes/{id}/workspaces/attach?name=project` on a running sandbox owned by the same tenant. The name selects its empty slot. |

When exporting the current paused state, `toTemplate` selects the result and `keepSource` controls retention of the source sandbox after successful finalization. To keep the original sandbox and create another from that state, export with `{"toTemplate":true,"keepSource":true}`, then pass the returned TemplateID to Create.

**Token encoding.** Both migration tokens use their text prefix (`kmt1.` or `kwt1.`) followed by unpadded Base64URL of a random 12-byte nonce, AES-256-GCM ciphertext and a 16-byte authentication tag. The two formats use distinct key derivations. Each complete token is limited to 512 KiB. Clients can pass tokens through without access to the tenant root keys.

<a id="sandbox-migration-token"></a>

### What a sandbox migration token preserves

The node encrypts a version 1 JSON record. Only `env`, `metadata`, `idleTimeout` and `autoReset` may be omitted. An explicit JSON `null` fails token validation.

| Fields | Meaning |
| --- | --- |
| `v`, `nodeSandboxID`, `stableID` | Format version, source node-local ID and stable instance identity. Import can use a different local ID while preserving `stableID`. |
| `templateID`, `profile`, `runtimeDigest` | The template originally used by this sandbox, its profile and the digest of the source node's default runtime at export. For memory restore, the target checks the runtime required by the [selected snapshot](sandbox-lifecycle.md#import-selection). |
| `resumeSourceKind`, `resumeSourceRef`, `resumeSandboxRef` | The state chosen for this export. The table below shows which artifact each field references. |
| `createdUnix`, `deadlineUnix`, `idleTimeout`, `autoPauseMemory`, `autoReset` | The sandbox's creation time, original lifecycle deadline, idle timeout and automatic pause/reset settings. |
| `env`, `metadata` | Application environment and portable metadata. |
| `apiSecretFingerprint`, `manifestKeyFingerprint` | The receiving node checks these against its admitted tenant credential pair. The tenant root keys stay on the nodes. |
| `serviceSecret`, `envdAccessToken`, `trafficAccessToken`, `forwardAccessToken` | The sandbox's existing service credentials. The `bare` profile carries empty envd and traffic token fields. |

**E** is a sandbox artifact containing disk state and configuration. **S** is a memory snapshot with a paired E. Both this token and a persistent TemplateID use the artifacts selected for export. Supplying `checkpointID` selects that checkpoint's artifacts. The instance metadata in the token still comes from the parent sandbox at export time.

| Published state | Migration token fields | Persistent TemplateID root | Separate fields in the HTTP response |
| --- | --- | --- | --- |
| Disk and configuration (E) | `resumeSourceKind="sandbox"`, `resumeSourceRef=E`, `resumeSandboxRef=""` | `sbx` encodes E | `sandboxRef=E` |
| Memory snapshot and paired disk state (S/E) | `resumeSourceKind="snapshot"`, `resumeSourceRef=S`, `resumeSandboxRef=E` | `snp` encodes S alone | `snapshotRef=S` and `sandboxRef=E` |

To import a memory snapshot for cold start, send `memory:false` to select its paired E. A whole-sandbox report with `refs:true` includes `sandboxRefs` and `removedRefs`, plus `snapshotRefs` for a memory snapshot. With `refs:false` the full dependencies are unknown. The response still carries `result` and the roots above and omits those lists. See [publication reports](sandbox-lifecycle.md#publication-and-migration).

<a id="export-template-id"></a>

### How to read a persistent TemplateID

The format is `<profile>-<kind>-<base64url(ref)>`. The profile is `e2b` or `bare`. Decode the final component as unpadded Base64URL to read one canonical portable root reference, such as a `manifest://` reference or a file reference with a named storage location. Whole-sandbox export produces `sbx` or `snp`. Build can also produce `img`. Clients can reuse the ID while the referenced artifacts and matching credentials remain available. See [template IDs and artifact references](node-build.md#artifact-identity).

<a id="workspace-migration-token"></a>

### What a workspace migration token preserves

The encrypted JSON is one `DiskV1` object. This example describes an 8 GiB disk with a top layer and one parent. `size` is the logical capacity in bytes. `base_from_refs` lists older layers from nearest to farthest and can be omitted for a single-layer disk.

```json
{
  "kind": "disk",
  "version": 1,
  "size": 8589934592,
  "base": "manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "base_from_refs": [
    "manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  ]
}
```

The destination sandbox chooses the disk name and guest mount paths. The HTTP response places `refs:true`, `diskRefs` and `removedRefs` alongside `result`. For the disk above, `diskRefs` lists the `a…` parent before the `b…` top layer because it is sorted and deduplicated. Attach uses the layer order preserved inside the token.

<a id="build-api"></a>

## Templates and Builds

Keep the registration response. In these paths, `{tid}` is the **transient** registration TemplateID and `{bid}` is its BuildID. Use the **canonical** TemplateID reported at `ready` to create a sandbox. See [Build inputs and publication](node-build.md#build-api) and [cancellation and deletion](node-build.md#cancel-and-delete-a-build-record).

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Register a Build | `POST /v3/templates` | Allowed tenant credentials. Supply template settings at registration, including any profile, resource requests, metadata, environment and Builder target. A workspace declaration requires an explicit Sandbox target. | **202** with `templateID` and `buildID`. Registration creates the record. Trigger it separately. |
| Negotiate a COPY upload | `GET /templates/{tid}/files/{hash}` | Registered template, context hash and configured `builder.files_storage`. Call the owning node directly. | **201** with `present` and `url`. If absent, upload the context to the presigned PUT URL before triggering the Build. |
| Trigger a Build | `POST /v2/templates/{tid}/builds/{bid}` | Both registration IDs. Supply the source (`fromImage` or `fromTemplate`), steps and any applicable start/ready commands. Upload required COPY contexts first. | **202**, empty body. Accepts the Build for execution. Poll status using the original IDs. |
| Read status and logs | `GET /templates/{tid}/builds/{bid}/status` | Both registration IDs. Optional `logsOffset` is the number of entries already read. | **200** with `status`, `logs`, `logEntries` and execution details. At `ready`, `templateID` identifies the published artifact. |
| Cancel execution | `POST /templates/{tid}/builds/{bid}/cancel` | Both registration IDs. Omit action options and the Builder header. No body required. | **202** while execution or cleanup remains, **204** when complete. The Build record remains available for diagnosis. |
| Delete the Build record | `DELETE /templates/{tid}` | Optional query `cancel=true` requests cancellation and deletion together. The Builder header can override `cancel`. No body required. | **204** once the record is gone, **202** with a status `Location` while pending. An active owner with no prior delete intent yields **409** unless cancellation is requested. Published artifacts are retained. |
| List ready templates | `GET /templates` | Tenant credentials. Call the owning node directly. | **200** array of tenant-visible ready templates with canonical IDs, Build IDs, profiles, targets and artifact kinds. |

<a id="groups"></a>

## Node Groups

Send one `X-API-KEY` header. Group names go in the query string. See [Node Group ownership and revision rules](cluster.md#node-group-persistence).

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| List Groups or read one | `GET /groups` | Omit `group` to list, with optional `limit` (1–128) and `cursor`. Supply only `group` to read one. | **200**. Listing returns owner-visible names and versions in `groups`, with an optional `next_cursor`. Reading a name returns `group`, `version` and private `context`. |
| Create or replace a Group | `PUT /groups` | Query `group`. Body contains the full `context` and `expected_version`. Use 0 for a new name, the observed revision for an update, or the tombstone revision for re-creation. Creation requires an allowed credential pair. | **200** with `group` and `version`. Subsequent admissions can use the committed context. |
| Delete a Group | `DELETE /groups` | Query `group` and `expected_version`, using the owner's observed revision. | **200** with `group` and `version`. The node clears the private context and retains the tombstone revision. |

<a id="observations"></a>

## Statistics and historical metrics

Use the original node-local SandboxID and owner credentials. These reads leave a paused sandbox paused. See [resource and traffic statistics](observability.md#native-stats-api), [native usage](observability.md#native-usage) and [historical metrics](observability.md#e2b-metrics-history).

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Read current resources | `GET /sandboxes/{id}/stats/resource` | A sandbox in `starting`, `running` or `pausing` with a reachable runtime owner. A paused sandbox returns **409**. | **200** with effective resource settings, available host measurements and any observed reservation. Missing measurements are omitted. |
| Read current ingress | `GET /sandboxes/{id}/stats/traffic` | Traffic observations from the node Proxy. | **200** with admission limits, parked and connected traffic, and idle evidence when available. |
| Read cumulative usage | `GET /sandboxes/{id}/stats/usage` | Optional `view=current` (default), `saved` or `history`. Only history accepts `cursor` and `limit` (1–100). | **200** with native usage for the selected view. History pages include a continuation cursor when more data remains. |
| Query historical metrics | `GET /sandboxes/{id}/metrics` | Registered Telemetry query service. The E2B handler accepts optional `start` and `end` as Unix seconds. | **200** with an array of E2B metric samples, possibly empty. An unavailable query service returns **503**. |

<a id="traffic-hold"></a>

## Sandbox traffic hold

A workload can report outstanding work that should prevent idle pause. See [traffic hold and release](node-proxy.md#traffic-hold).

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Read the hold count | `GET /sandboxes/{id}/traffic/hold` | Owner credentials. | **200** with `{"value":n}`, the stored count. Reading leaves the sandbox in its current state. |
| Set the hold count | `PUT /sandboxes/{id}/traffic/hold` | Running sandbox. Body contains nonnegative integer `value` and optional `ifMatch`. Positive values require all registered traffic Proxies to be ready and support hold, with at least one present. | **200** with the resulting `value`. Releasing the last hold starts a new idle interval. A stale `ifMatch` returns **409** with the current count. |

<a id="exec-session"></a>

## Native exec session

The Conductor issues the token. Send it in `X-Access-Token` on the subsequent Proxy CONNECT request. See [exec session and CONNECT](node-proxy.md#exec-session-api).

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Authorize native exec | `POST /sandboxes/{id}/exec-sessions` | Owner's `X-API-KEY`. Optional JSON fields `ttlSeconds` and `conditions` constrain the token. For a missing target, `X-Kuasar-Migration-Token` can supply its migration token. | **201** with `execAccessToken`. A missing target can be imported and a paused target resumed. The guest command runs only after a separate data-plane request. |

<a id="health"></a>

## Node health

| Operation | Method and path | Request and prerequisites | Success and effects |
| --- | --- | --- | --- |
| Check the API listener | `GET /health` | No credentials or body required. | **204**, empty body. The Conductor HTTP handler answered. To verify that clients can reach a guest, use the [deployment check](node-proxy.md#connect-a-client). |
