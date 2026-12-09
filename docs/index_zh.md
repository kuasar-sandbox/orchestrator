[English](index.md) | [简体中文](index_zh.md)

# Orchestrator 使用指南

首次本地体验请按主项目的[快速开始](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart_zh.md)执行第一个 Guest 命令；该流程启动的是私有 quickstart 节点，不是站点部署。部署自己的应用或生产环境，应从主项目的[生产部署流程](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/deployment_zh.md#production-start)开始，再使用本指南了解 Orchestrator 组件契约。请求已经失败时，从[原 Sandbox 或 Build 的排查入口](#diagnose-existing-work)开始。升级服务或遇到数据库故障时，参见[升级与恢复](#upgrade-and-recovery)。

[节点 HTTP API 清单](node-api_zh.md) · [导出整个沙箱](node-api_zh.md#sandbox-export) · [导出单个 Workspace](node-api_zh.md#workspace-export)

<a id="node-and-sandbox"></a>

## 运维节点与工作负载

| 任务 | 从这里开始 | 下一步 |
| --- | --- | --- |
| 启用节点 | [检查 Conductor、Proxy 及两个入口](node_zh.md#operate-a-node) | [解析已安装的配置及覆盖文件](node_zh.md#configuration-files) |
| 构建应用模板 | [选择产物，注册、触发并轮询 Build](node-build_zh.md#client-workflow) | 当 Build 达到 `ready` 时，保存返回的 canonical TemplateID。 |
| 用临时 Sandbox 验证新部署 | [通过 SDK 验证 API 和数据路径](node-proxy_zh.md#connect-a-client) | 示例会创建 Sandbox、执行命令、写入并读取文件，最后删除这个临时 Sandbox。 |
| 运行工作负载并保存状态 | [创建、执行、暂停和重新连接](sandbox-lifecycle_zh.md#recommended-workflow) | [捕获 Checkpoint](sandbox-lifecycle_zh.md#capture-and-pause) · [选择导出来源，确认保留对象](sandbox-lifecycle_zh.md#export-source-retention) |
| 交接单块 Workspace 磁盘 | [声明、接入和导出 Workspace](sandbox-lifecycle_zh.md#workspace-storage) | [调用 Workspace HTTP API](node-api_zh.md#workspace-api) · [使用导出结果](node-api_zh.md#export-results) |

<a id="cluster-and-extensions"></a>

### 运维集群或扩展服务

| 任务 | 从这里开始 | 下一步 |
| --- | --- | --- |
| 增加第二个计算节点 | [部署 Registry 和 Router，检查 Group 发布情况](cluster_zh.md#minimum-cluster) | [通过 Router 运行业务](cluster_zh.md#client-onboarding) |
| 选择 Registry 存储 | [比较 SQLite、PostgreSQL 和 FoundationDB](cluster-storage_zh.md#storage-backend-choice) | 以各 Registry 的服务身份确认连接的后端和 namespace。 |
| 集成自定义服务 | [构建 Conductor、Proxy 或 Telemetry 示例](extensions_zh.md#examples) | [Conductor Hook](extensions_zh.md#conductor-lifecycle-hooks) · [Proxy worker](extensions_zh.md#proxy-worker-extension) · [Telemetry 启动](extensions_zh.md#telemetry-bootstrap-and-extension) |

<a id="diagnose-existing-work"></a>

## 排查已有 Sandbox 或 Build

保留请求的响应、操作时间、访问的入口和原对象 ID。经过 Router 的请求还要保留 Group。先对[受影响的对象做只读检查](observability_zh.md#diagnose-a-request)。

| 现象 | 先检查什么 |
| --- | --- |
| Sandbox 已受理，但 Guest 无法访问 | [按原 SandboxID 查状态、流量和 journal 记录](observability_zh.md#diagnose-a-request) · [目标服务需要的凭据](node-proxy_zh.md#authorization) |
| 新任务等待准入，或集群请求找不到合格节点 | [节点容量和预留](node-resource_zh.md#operate-resources) · [Group 发布和选点诊断](cluster_zh.md#cluster-selection-diagnostics) |
| Build 超时或停止推进 | [用注册时的 transient TemplateID 和 BuildID 查询状态](node-build_zh.md#build-api) · [取消 Build 或删除记录](node-build_zh.md#cancel-and-delete-a-build-record) |
| 需要核对用量或排查特定时间段 | [读取累计用量](observability_zh.md#native-usage) · [查询历史指标](observability_zh.md#e2b-metrics-history) |

<a id="upgrade-and-recovery"></a>

## 升级或恢复已有部署

| 操作 | 执行前要核实的事项 |
| --- | --- |
| 升级节点进程 | 替换进程前，核对 [Conductor 与 Proxy 的通信协议](node-proxy_zh.md#route-synchronization)和 [Conductor 与 Builder 的任务版本](node-build_zh.md#task-handoff)。 |
| 重启节点或恢复损坏的节点数据库 | 例行重启按[执行归属对账流程](node_zh.md#restart-reconciliation)处理。数据库损坏时，启动 Conductor 前先[保全数据库、密钥和在运行的单元清单](node_zh.md#node-database-recovery)。 |
| 恢复 Registry 元数据 | [选择同一 schema 备份恢复或从空库重建](cluster-storage_zh.md#storage-restore-boundary)，重新开放准入前核对 Registry 与各节点的执行归属。 |
| 恢复或转移单个 Sandbox | [选择 Reset 或保留现有数据](sandbox-lifecycle_zh.md#reset-and-retention) · [选择导出来源并确认哪些对象会保留](sandbox-lifecycle_zh.md#export-source-retention) |
