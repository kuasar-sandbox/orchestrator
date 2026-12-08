[English](index.md) | [简体中文](index_zh.md)

# Orchestrator guides

For a first installation, follow the [platform Quick Start](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart.md) through the first guest command. On an installed system, choose a guide by the operation you need to perform.

<a id="node-and-sandbox"></a>

## Run a node and its workloads

| Task | Start here | When you need the details |
| --- | --- | --- |
| Bring a node into service | [Check Conductor, Proxy and their endpoints](node.md#operate-a-node) | [Resolve configuration overlays](node.md#configuration-files) · [Reconcile after restart](node.md#restart-reconciliation) |
| Build an application template | [Choose the build output and wait for its canonical TemplateID](node-build.md#client-workflow) | [Configure the builder](node-build.md#build-configuration) · [Cancel a Build or delete its record](node-build.md#cancel-and-delete-a-build-record) |
| Run and preserve a sandbox | [Create, execute, pause and reconnect](sandbox-lifecycle.md#recommended-workflow) | [Capture a checkpoint](sandbox-lifecycle.md#capture-and-pause) · [Reset or delete a sandbox](sandbox-lifecycle.md#reset-and-retention) · [Export and import](sandbox-lifecycle.md#export-import-command) |
| Connect an SDK or CLI | [Check the API and data endpoints](node-proxy.md#connect-a-client) | [Bind tenant credentials](node-proxy.md#credential-model) · [Authorize a native exec session](node-proxy.md#exec-session-api) |
| Diagnose an admission failure | [Inspect capacity, reservations and pressure](node-resource.md#operate-resources) | [Configure pools](node-resource.md#resource-pools) · [Recover reservations](node-resource.md#recovery) |
| Investigate a request or usage | [Start with the SandboxID or BuildID](observability.md#diagnose-a-request) | [Find journal records](observability.md#journal-encoding-and-queries) · [Read cumulative usage](observability.md#native-usage) · [Query historical metrics](observability.md#e2b-metrics-history) |

<a id="cluster-and-extensions"></a>

## Operate a cluster or extend a service

| Task | Start here | When you need the details |
| --- | --- | --- |
| Add a second compute node | [Deploy Registry and Router and check Group eligibility](cluster.md#minimum-cluster) | [Inspect Node Group state](cluster.md#node-group-persistence) · [Diagnose a selection failure](cluster.md#cluster-selection-diagnostics) |
| Choose Registry storage | [Compare SQLite, PostgreSQL and FoundationDB](cluster-storage.md#storage-backend-choice) | [Restore Registry metadata](cluster-storage.md#storage-restore-boundary) |
| Integrate a custom service | [Build the matching Conductor, Proxy or Telemetry example](extensions.md#examples) | [Conductor lifecycle hooks](extensions.md#conductor-lifecycle-hooks) · [Proxy worker extension](extensions.md#proxy-worker-extension) · [Telemetry bootstrap](extensions.md#telemetry-bootstrap-and-extension) |
