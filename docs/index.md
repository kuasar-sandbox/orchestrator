[English](index.md) | [简体中文](index_zh.md)

# Orchestrator guides

For a first local trial, follow the [platform Quick Start](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart.md) through the first Guest command; it starts a private quickstart node and is not a site deployment. For an application or production installation, start with the platform [production deployment path](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/deployment.md#production-start), then use this guide for the Orchestrator component contracts. If a request has already failed, start with [the existing sandbox or Build](#diagnose-existing-work). For a service upgrade or database incident, go to [upgrade and recovery](#upgrade-and-recovery).

[Node HTTP API reference](node-api.md) · [Export a sandbox](node-api.md#sandbox-export) · [Export one workspace](node-api.md#workspace-export)

<a id="node-and-sandbox"></a>

## Run a node and its workloads

| Task | Start here | Next step |
| --- | --- | --- |
| Bring a node into service | [Check Conductor, Proxy and both endpoints](node.md#operate-a-node) | [Resolve the installed configuration and its overlays](node.md#configuration-files) |
| Build an application template | [Select the output and register, trigger and poll the Build](node-build.md#client-workflow) | Save the canonical TemplateID when the Build reaches `ready`. |
| Validate a new deployment with a disposable sandbox | [Exercise the SDK API and data paths](node-proxy.md#connect-a-client) | The example creates a sandbox, runs a command, writes and reads a file, and deletes that sandbox. |
| Run and preserve a workload | [Create, execute, pause and reconnect](sandbox-lifecycle.md#recommended-workflow) | [Capture a checkpoint](sandbox-lifecycle.md#capture-and-pause) · [Choose what to export and retain](sandbox-lifecycle.md#export-source-retention) |
| Hand off one Workspace disk | [Declare, attach and export a Workspace](sandbox-lifecycle.md#workspace-storage) | [Use the Workspace HTTP API](node-api.md#workspace-api) · [Consume the export result](node-api.md#export-results) |

<a id="cluster-and-extensions"></a>

### Operate a cluster or extend a service

| Task | Start here | Next step |
| --- | --- | --- |
| Add a second compute node | [Deploy Registry and Router and verify Group publication](cluster.md#minimum-cluster) | [Run a workload through the Router](cluster.md#client-onboarding) |
| Choose Registry storage | [Compare SQLite, PostgreSQL and FoundationDB](cluster-storage.md#storage-backend-choice) | Verify that each Registry uses the intended backend and namespace. |
| Integrate a custom service | [Build the Conductor, Proxy or Telemetry example](extensions.md#examples) | [Conductor hooks](extensions.md#conductor-lifecycle-hooks) · [Proxy worker](extensions.md#proxy-worker-extension) · [Telemetry bootstrap](extensions.md#telemetry-bootstrap-and-extension) |

<a id="diagnose-existing-work"></a>

## Diagnose an existing sandbox or Build

Keep the response, operation time, endpoint and original IDs. For a routed request, also keep the Group. Start with [read-only checks on the affected object](observability.md#diagnose-a-request).

| Symptom | Inspect first |
| --- | --- |
| A sandbox was accepted but the guest is unreachable | [State, traffic statistics and journal records for the same SandboxID](observability.md#diagnose-a-request) · [Credential required by the target service](node-proxy.md#authorization) |
| New work is waiting or a cluster request has no eligible node | [Node capacity and reservations](node-resource.md#operate-resources) · [Group publication and selection](cluster.md#cluster-selection-diagnostics) |
| A Build timed out or stopped progressing | [Request status with its transient TemplateID and BuildID](node-build.md#build-api) · [Cancel the Build or delete its record](node-build.md#cancel-and-delete-a-build-record) |
| You need to reconcile an account or investigate a time window | [Read cumulative usage](observability.md#native-usage) · [Query historical metrics](observability.md#e2b-metrics-history) |

<a id="upgrade-and-recovery"></a>

## Upgrade or recover an installation

| Operation | Decision to make before proceeding |
| --- | --- |
| Upgrade node processes | Check the [Conductor–Proxy protocol](node-proxy.md#route-synchronization) and [Conductor–Builder task version](node-build.md#task-handoff) before replacing processes. |
| Restart a node or recover a damaged node database | For a routine restart, follow [execution reconciliation](node.md#restart-reconciliation). For database damage, [preserve the database, its keys and running-unit inventory](node.md#node-database-recovery) before starting Conductor. |
| Restore Registry metadata | [Choose same-schema restore or a fresh rebuild](cluster-storage.md#storage-restore-boundary) and reconcile the Registry view with the nodes before reopening admission. |
| Recover or transfer one sandbox | [Choose Reset or retention](sandbox-lifecycle.md#reset-and-retention) · [Choose the export source and check what survives](sandbox-lifecycle.md#export-source-retention) |
