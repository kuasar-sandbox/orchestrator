[English](README.md) | [简体中文](README_zh.md)

# 定制 telemetry

本示例是可运行的静态 App 集成入口。公共 SDK 与生命周期契约见[应用扩展](../../docs/extensions_zh.md#examples)；部署和运行要求仍由对应能力文档维护。

在仓库根目录，按[所选源码构建工作区](../../CONTRIBUTING_zh.md)使用开发用户构建，再单独安装产物：

```sh
mkdir -p out
CGO_ENABLED=0 go build -o out/custom-telemetry ./examples/custom-telemetry
sudo install -D -o root -g root -m 0755 out/custom-telemetry /opt/kuasar/bin/custom-telemetry
```

保护 executable，禁止 group/world 写入。root 启动要求 root 属主；非 root 启动接受
root 或服务 UID 属主。在独立 `telemetry.yaml` 的 `paths.telemetry_executable` 设置
绝对路径，然后通过 `node-ctl telemetry serve --config /etc/node-ctl/telemetry.yaml`
启动。直接执行会被拒绝。node-ctl 校验文件、创建 sealed bootstrap 并原地替换进程；
定制启动失败不会回退到内置实现。

`proxy_netns` 配置通过 `Config.ProxyNetNS` 传入 `Configure`.
它选择两种沙箱 OTLP listener 的 namespace, 不移动 executable 或其远端 client.
早期 Preview 的 `sandbox_netns` key 必须改名, strict bootstrap/config decode 拒绝旧名称.
部署方法见 [management 网络](../../docs/observability_zh.md#guest-otlp).

`Configure` 在 store/listener 前执行一次. Config 保存声明, Runtime 保存进程内
binding. 示例记录 lifecycle start/stop 并注册 `privatedeployment` processor factory.
Exporter 凭据通过组件选项中的原生 config provider 提供, 如 `${env:OTLP_TOKEN}`;
provider 失败会终止启动, 不会改选其他凭据.
[telemetry.yaml](telemetry.yaml) 是完整的只写示例。Guest 指标由 `envd` 和
`sandboxotlp` 采集，Host 指标通过 `otlp/host` 接收。指标经自定义处理器和批处理器
传给 OTLP HTTP 导出器。用 `OTLP_ENDPOINT` 设置目标地址。未选择读取器时
`/metrics` 不可用，conductor 的原生统计仍可使用。

按照 [Host OTLP 配置说明](../../docs/observability_zh.md#host-otlp-receiver)
创建 `kuasar-telemetry` 组，确保服务和受信任的 Host 生产者可以访问
`/run/sandbox-telemetry/host.sock`。已有部署从 `sandboxstats` 迁移时，先将 Host
接收器加入管线，再升级生产者。确认导出端收到运行中沙箱由
`sandbox.telemetry.source=runner` 上报的用量后，再移除 `sandboxstats`。
过渡期间看板应区分两个来源。

在 `collector.processors` 添加 `privatedeployment: {}`, 并将 `privatedeployment` 加入
需要它的 pipeline `processors` 列表. 注册 factory 本身不会将它插入所有 pipeline.
`collector.go` 展示普通 mutating Collector processor. 来源身份已经接纳到每个 pdata
resource, 标准 batch、queue、retry 可以丢失原请求 context, 也可以组合多个 resource.
不同沙箱身份不能合并进同一 resource. Pause/delete 不丢弃已接纳历史, 用户
`application.run_id` 会保留. 静态 factory 可增加 receiver、processor、exporter、
connector、Collector extension、config provider、converter; 实例与 pipeline 边仍由
声明配置决定.

[query.yaml](query.yaml) 是独立 query-only 配置: 选择 Prometheus Reader 和
[query.go](query.go) 中真正的 HTTP handler, 不启动 Collector 或本地存储. 配置
query endpoint 和受保护的读凭据. 请求
`/sandboxes/{SandboxID}/metrics?metric=task_temperature` 返回 raw 通用 `Series`
JSON, 响应 header 为 `X-Metrics-Contract: kuasar-example-series-v1`. 重复 `metric`
参数最多选择 64 个精确后端名称. 此响应是独立合同; E2B SDK 必须选择
`query.handler: e2b`. Conductor 对两者都保持透明转发. Handler 的 Reader 绑定
已授权精确 SandboxID, client 参数或替换 context 都不能让它查询其他沙箱.

定制 Reader 使用 `query.backend: custom` 并绑定 `Runtime.QueryBackend`, 实现
`extension.QueryBackend`: 基于 Selection 的 Bounds、通用 Series Query 与 Shutdown.
不要求 Write 或 Collector graph. `Runtime.QueryHeaders` 为内建 Prometheus/ClickHouse
backend 提供读凭据; 原生 Collector config provider 独立提供 exporter 凭据.
Provider 失败不会回退 YAML 或本地 DB. `local.enabled` 显式创建可选 TSDB,
`sandboxlocal` 经 Collector 写入它. `extension` 包没有 OTel 类型、动态 registry
或 DI container.

完整契约见 [telemetry 规范](../../docs/observability_zh.md#telemetry) 和
[扩展指南](../../docs/extensions_zh.md#telemetry-bootstrap-and-extension)。
