[English](cluster-storage.md) | [简体中文](cluster-storage_zh.md)

# Cluster metadata storage

Registry uses one shared metadata implementation on SQLite, PostgreSQL or
FoundationDB, including execution ownership and completed Node Group support.
Node owns private Group context; Registry authenticates and selects from published
support. Router and the optional Placer use Registry protocols and do not open
the database. Start with the [minimum two-node cluster](cluster.md#minimum-cluster).

[Choose a backend](#storage-backend-choice) · [Upgrade or restore Registry](#storage-restore-boundary) · [Look up transaction and revision semantics](#storage-engine-contract) · [Check size and observation limits](#storage-bounds)

<a id="storage-backend-choice"></a>

## Choose and configure a backend

Choose a backend before first startup:

| Backend | Deployment | Required durable input |
|---|---|---|
| SQLite | One Registry serving multiple compute Nodes | Private persistent local database file; do not share it between Registry processes or use a network filesystem |
| PostgreSQL | One or more Registry peers | One database, the same SQL schema/table and Registry namespace, and a service environment variable containing the DSN |
| FoundationDB (default) | One or more Registry peers | Reachable database, readable cluster file, and the same namespace |

Generate the full role configuration with `run-cluster-ctl config registry
--template`; choose the backend in that file. For example, the storage portion of
a **single-Registry** setup is:

```yaml
storage:
  backend: sqlite                 # fdb (default), sqlite, postgres
  namespace: example/records-v2/   # identical for Registry peers
  sqlite_path: /var/lib/cluster-ctl/metadata.sqlite
  # postgres_dsn_env: CLUSTER_STORAGE_POSTGRES_DSN  # used only with backend: postgres
foundationdb:
  cluster_file: /etc/foundationdb/fdb.cluster
  prefix: example/                # legacy namespace base, if namespace omitted
```

Only the selected backend is opened. PostgreSQL credentials come from the named
environment variable, not YAML or the membership API. For example, set
`CLUSTER_STORAGE_POSTGRES_DSN` to the deployment's PostgreSQL connection string
and select `backend: postgres`. For the shipped systemd unit, create a root-owned
mode-0600 `/etc/cluster-ctl/storage.env` containing
`CLUSTER_STORAGE_POSTGRES_DSN=postgresql://...` with the actual database, user,
password and TLS requirements. Add a service drop-in:

```ini
# /etc/systemd/system/cluster-registry.service.d/storage.conf
[Service]
EnvironmentFile=/etc/cluster-ctl/storage.env
```

Run `systemctl daemon-reload` and start/restart this Registry through its normal
maintenance procedure. An `export` in an operator's shell does not configure an
already managed systemd service. Do not print the DSN in diagnostics or pass it
as a command-line argument. Check [backend identity](#verify-storage-identity) for each peer.
Backend, namespace and connection changes require restart. A membership
`https://` advertisement requires the matching listener certificate/key and peer
trust; it does not enable TLS by itself.

SQLite requires a persistent local file and a single Registry member in every
configured membership version. It uses WAL, `synchronous=FULL` and immediate
write transactions. PostgreSQL uses serializable transactions and
`synchronous_commit=on`; startup rejects `fsync=off`. Database replication,
failover, backup and restoring a consistent history remain deployment concerns.
The tested FoundationDB client/server version is 7.3.77 with API 730.

**Source-development option:** a pure-Go build for SQLite/PostgreSQL needs no
FDB headers, libraries, build tag or CGO. Release users keep the complete native
archive and `run-cluster-ctl`; rebuilding is not an installation step:

```sh
CGO_ENABLED=0 go build -o cluster-ctl ./cmd/cluster-ctl
./cluster-ctl registry --config registry.yaml
```

The existing native release still includes the FDB-capable binary and bundled
runtime. `make build-cluster-native` / `run-cluster-ctl` remain its supported
build/launch path. Selecting FDB in a pure-Go build fails with an explicit error.

<a id="verify-storage-identity"></a>

### Verify the backend as the Registry service

Before opening admission, check the configuration used by each service instance, including its effective `storage.namespace`.

- **SQLite.** Confirm the single Registry service can open the intended persistent local `storage.sqlite_path` and write to its containing directory for WAL files. Verify the mounted path in the service's filesystem view.
- **PostgreSQL.** Each peer must use the same PostgreSQL deployment, database, **SQL schema and table**, and Registry namespace. Startup and transactions use the unqualified name `kuasar_storage_v2`; the service role's `search_path` determines which table it resolves. Provision the appropriate privileges for initial schema setup and normal reads/writes. After initialization, connect using each peer's actual service role, connection options and database, and run the read-only query below. All peers should identify the same database, schema and relation. An empty result means the table does not resolve for that connection.
- **FoundationDB.** As the service user, verify that its configured cluster file is readable and identifies the intended FDB deployment. Run the matching FDB client's `fdbcli -C /path/to/fdb.cluster --exec "status minimal"` against that file and confirm the configured namespace separately.

```sql
SELECT current_database() AS database_name, n.nspname AS schema_name, c.relname AS table_name
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.oid = pg_catalog.to_regclass('kuasar_storage_v2');
```

<a id="storage-restore-boundary"></a>
<a id="schema-and-upgrade-boundary"></a>

## Upgrade or restore Registry

This is record schema v2. SQL uses the private `kuasar_storage_v2` KV table with
a namespace hash; FDB uses the configured namespace plus private record keys.
When `storage.namespace` is omitted, it defaults to
`foundationdb.prefix + "records-v2/"`. With the default legacy prefix this is
`kuasar-sandbox/cluster/records-v2/`.

### Rebuild from the experimental FDB schema

The earlier experimental schema has no in-place conversion. Use this procedure for execution state that can be recreated:

1. Close admission on the old version, finish or explicitly remove work owned by this deployment, then stop the old roles. Retain the old database separately.
2. Start the new version with a fresh Registry database or namespace and fresh Node state. Reinstall tenant roots and apply Groups.
3. Recreate Sandboxes from compatible canonical artifacts and their dependencies. The new Sandboxes receive new execution identities.

### Restore a backup of the same schema

1. Close admission and stop all Registry, Router and Placer processes that could write or cache the old history. Preserve the corresponding Node databases, encryption keys and execution ownership information.
2. Restore a consistent backup of the same namespace with the backend's native procedure. For SQLite, include committed data still in its WAL. Restore the [list cursor key](cluster.md#cluster-list-pagination) with its namespace. Keep separate backups for tenant roots, canonical artifacts and their complete dependencies.
3. Reconcile restored Registry ownership with the actual Node execution state, restart consumers of the old history and reopen admission only after ownership is confirmed. Restoring Registry metadata does not roll back running Nodes.

If Registry execution ownership is lost, the control plane cannot reconstruct the old identities from Node databases, route events, Group definitions or portable snapshots. See [execution ownership and recovery](cluster.md#registry-state-ownership-and-disaster-recovery-boundaries).

<a id="storage-engine-contract"></a>

## Shared implementation and engine contract

`internal/cluster/metadata` defines business records and repository contracts.
`internal/cluster/metastore` implements them once. `internal/storage/record`
provides record identities, revisions, integrity, chunks and conditional writes.
`internal/storage` defines ordered byte keys, `View`, `Update`, `Get`, `GetMany`,
bounded `Scan`, `Put` and `Delete`; observation is a separate capability.
`internal/storage/sqlengine` and `internal/fdbdriver` contain backend adaptation.
An architecture test rejects business-package imports in the storage packages.
Registry receives repositories, never a generic transaction closure.

Engine callbacks execute once. Reads use a consistent snapshot; writes are
serializable, include absent keys/range predicates, and read their own writes.
`GetMany` preserves order, duplicates and absence versus an empty value. Range
ordering is byte-lexicographic and cursors are exclusive. Pagination across
transactions does not retain one snapshot.

Only a definitely aborted transaction returns `ErrRetry`. The record layer may
retry it within a four-second operation deadline while retaining the original
identity and revision conditions established by `Get` and `Expect`.
`CheckCurrent` re-evaluates a current eligibility predicate in each physical
transaction without pinning that read's revision across retries. For example,
heartbeat or count updates that leave a selected Node eligible do not invalidate
the selection; a Node that becomes ineligible returns `Conflict`. The read still
participates in native transaction conflict detection, and any prior `Get` or
`Expect` condition remains in force. This does not authorize a new identity or
selection. A range scan on a retry is a new range read: callers needing a specific
candidate or snapshot must keep its explicit identity/version or use a business
snapshot protocol. Unknown commit outcomes are never automatically replayed.
Results and Node RPC side effects are published only after confirmation.

Versions retain the ten-byte / 20-hex representation. They monotonically order
one logical key in one namespace, including deletion and recreation; they are
not native versionstamps, wall clocks or a global commit order. An atomic record
mutation assigns `max(previous revisions of mutated keys)+1` to its writes.
Missing visible records still use zero for expected absence. Hidden revision
cells retain the original logical identity and survive deletion to prevent ABA.
They grow with the number of distinct identities ever mutated and cannot be
garbage-collected by an ordinary TTL. Namespace replacement/restoration requires
discarding old process caches and defining a new history boundary.

Long equality-key components are hashed in the common codec; original identities
remain in headers and revision cells and are checked. Scope prefixes survive.
This does not promise user-string lexicographic ordering of hashed components.
Fields requiring ordering use short, fixed-width encodings. Hashing is shared
by all backends, not a hidden SQL-driver behavior.

<a id="storage-bounds"></a>

## Bounds and observation

| Bound | Contract |
|---|---|
| Physical key | 2,048 bytes, independent of namespace |
| Physical value | 100,000 bytes |
| Record chunks | 64 KiB with length, count, identity and SHA-256 checks |
| Logical transaction budget | Below 9,000,000 accounted bytes; staging is bounded too |
| Native transaction budget | Also enforced; FDB includes namespace/conflict-range overhead under 10 MB |
| Scan request | 1–1,024 rows, 1 byte–2 MiB byte budget |
| Large first item | One item may exceed the requested page byte budget, allowing progress |
| Batch point read | At most 1,024 keys |
| One observation | 1–256 durable conditions |
| Observation owner budget | 8,192 slots, including 256 reserved for catalogs |

A route read returns its durable revision condition. Arming compares that
condition again, so a change between read and registration immediately
invalidates. FDB watches durable revision cells. SQL owners coalesce duplicate
keys and poll in batches of 256 with a 100 ms fallback; local writes wake the
poller immediately. PostgreSQL LISTEN/NOTIFY accelerates the same reread and
carries no business payload. LISTEN is established before its state recheck;
connection loss invalidates active observations. Missing/coalesced notifications
cannot replace or lose the persistent revision check. Cancel and Close wait for
resource reclamation; reservations survive sequential rearming.

## Validate storage changes

Use the [source build and test workflow](../CONTRIBUTING.md#build-and-test) in a matching source workspace. `make test-source` covers storage and repository behavior on all three backends, including conditional updates, deletion and recreation, unknown commit outcomes, route observation, Group publication and credential reclamation. The [source gate](../test/source/source_gate.py) defines the commands and environment. Use the [cluster product cases](../CONTRIBUTING.md#node-validation) to exercise a particular topology with real Nodes.
