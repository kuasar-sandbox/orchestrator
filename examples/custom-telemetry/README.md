[English](README.md) | [简体中文](README_zh.md)

# Custom telemetry

This is a runnable static App integration. The complete public SDK and lifecycle contracts belong to [application extensions](../../docs/extensions.md#examples); deployment and operational requirements stay with the corresponding capability document.

From the repository root, use the [selected-source build workspace](../../CONTRIBUTING.md) and build as your development user. Install the completed executable separately:

```sh
mkdir -p out
CGO_ENABLED=0 go build -o out/custom-telemetry ./examples/custom-telemetry
sudo install -D -o root -g root -m 0755 out/custom-telemetry /opt/kuasar/bin/custom-telemetry
```

Protect the executable against group/world writes. Root dispatch requires root
ownership; non-root dispatch accepts root or the service's UID. Set its absolute
path in `paths.telemetry_executable` of the independent `telemetry.yaml`, then run
`node-ctl telemetry serve --config /etc/node-ctl/telemetry.yaml`. Direct execution
is rejected. Node-ctl validates the file, creates sealed bootstrap, and replaces
itself in place; there is no fallback after a custom startup failure.

The same `proxy_netns` configuration reaches `Configure` as `Config.ProxyNetNS`.
It selects both sandbox OTLP listeners' namespace without moving the executable
or remote clients. The early Preview `sandbox_netns` key is rejected by strict
bootstrap/config decoding. See the [management deployment](../../docs/observability.md#guest-otlp).

`Configure` runs once before stores/listeners. Config contains declarations;
Runtime contains process-local bindings. The example logs lifecycle start/stop and
registers the `privatedeployment` processor factory. Native config providers supply
exporter credentials through component options, for example `${env:OTLP_TOKEN}`;
provider failure fails startup instead of selecting alternative credentials.
[telemetry.yaml](telemetry.yaml) is a complete write-only example. It collects
Guest metrics through `envd` and `sandboxotlp`, and Host metrics through
`otlp/host`. The custom processor and batch processor feed the OTLP HTTP
exporter. Set `OTLP_ENDPOINT` to the destination. Without a reader, `/metrics`
remains unavailable. Native conductor stats continue to work.

Use the [Host OTLP setup](../../docs/observability.md#host-otlp-receiver)
to create the `kuasar-telemetry` group and allow the service and trusted Host
producers to access `/run/sandbox-telemetry/host.sock`. When migrating a
`sandboxstats` deployment, add the Host receiver to the pipeline first, then
upgrade the producers. Verify that the exporter receives usage from
`sandbox.telemetry.source=runner` for running sandboxes before removing
`sandboxstats`. Keep the two sources separate in dashboards during the transition.

Add `privatedeployment: {}` to `collector.processors` and include
`privatedeployment` in the desired pipeline's `processors` list. Merely registering
a factory does not insert it into every pipeline. `collector.go` demonstrates a
normal mutating Collector processor. Source identity is already accepted into
each pdata resource, so standard batch, queue and retry can lose the original
request context and combine multiple resources. Do not merge different sandbox
identities into a single resource. Pause/delete does not discard accepted history,
and user `application.run_id` is retained. Native static factories may add
receivers, processors, exporters, connectors, Collector extensions, config
providers and converters; instances and pipeline edges stay declarative.

[query.yaml](query.yaml) is a separate query-only configuration: it selects the
Prometheus Reader and the real HTTP handler in [query.go](query.go), without
Collector or local storage. Set the query endpoint and protected read credentials.
`/sandboxes/{SandboxID}/metrics?metric=task_temperature` returns raw generic
`Series` JSON with `X-Metrics-Contract: kuasar-example-series-v1`. Repeated `metric`
parameters select up to 64 exact backend names. This response is its own contract;
E2B SDKs must use `query.handler: e2b`. Conductor keeps opaque forwarding for both.
The handler's Reader is bound to the authorized exact SandboxID and cannot query
another sandbox through client parameters or a replacement context.

A custom Reader binds `Runtime.QueryBackend` with `query.backend: custom` and
implements `extension.QueryBackend`: Selection-based Bounds, generic Series Query
and Shutdown. No Write method or Collector graph is required. `Runtime.QueryHeaders`
provides read credentials for built-in Prometheus/ClickHouse backends; native
Collector config providers independently supply exporter credentials. A provider
error does not fall back to YAML or local DB. `local.enabled` explicitly creates
the optional TSDB, and `sandboxlocal` exports to it through Collector. The
`extension` package has no OTel types, dynamic registry or DI container.

See the complete [telemetry specification](../../docs/observability.md#telemetry) and
[extension contract](../../docs/extensions.md#telemetry-bootstrap-and-extension).
