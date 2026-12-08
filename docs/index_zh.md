[English](index.md) | [简体中文](index_zh.md)

# Orchestrator 使用指南

首次安装请按主项目的[快速开始](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart_zh.md)执行第一个 Guest 命令。已有部署可按要完成的操作选择下列指南。

<a id="node-and-sandbox"></a>

## 运维节点与工作负载

| 任务 | 从这里开始 | 相关操作 |
| --- | --- | --- |
| 启用节点 | [检查 Conductor、Proxy 及其入口](node_zh.md#operate-a-node) | [解析多文件配置](node_zh.md#configuration-files) · [重启后对账](node_zh.md#restart-reconciliation) |
| 构建应用模板 | [选择构建产物，等待并取得 canonical TemplateID](node-build_zh.md#client-workflow) | [配置 Builder](node-build_zh.md#build-configuration) · [取消 Build 或删除记录](node-build_zh.md#cancel-and-delete-a-build-record) |
| 运行沙箱并保存状态 | [创建、执行、暂停和重新连接](sandbox-lifecycle_zh.md#recommended-workflow) | [捕获 Checkpoint](sandbox-lifecycle_zh.md#capture-and-pause) · [重置或删除沙箱](sandbox-lifecycle_zh.md#reset-and-retention) · [导出与导入](sandbox-lifecycle_zh.md#export-import-command) |
| 接入 SDK 或 CLI | [检查 API 入口和数据入口](node-proxy_zh.md#connect-a-client) | [绑定租户凭据](node-proxy_zh.md#credential-model) · [授权 native exec 会话](node-proxy_zh.md#exec-session-api) |
| 排查资源准入失败 | [检查容量、预留和压力](node-resource_zh.md#operate-resources) | [配置资源池](node-resource_zh.md#resource-pools) · [恢复预留](node-resource_zh.md#recovery) |
| 排查请求或核对用量 | [从 SandboxID 或 BuildID 开始](observability_zh.md#diagnose-a-request) | [查找 journal 记录](observability_zh.md#journal-encoding-and-queries) · [读取累计用量](observability_zh.md#native-usage) · [查询历史指标](observability_zh.md#e2b-metrics-history) |

<a id="cluster-and-extensions"></a>

## 运维集群或扩展服务

| 任务 | 从这里开始 | 相关操作 |
| --- | --- | --- |
| 增加第二个计算节点 | [部署 Registry 和 Router，检查 Group 选点资格](cluster_zh.md#minimum-cluster) | [检查 Node Group 状态](cluster_zh.md#node-group-persistence) · [排查选点失败](cluster_zh.md#cluster-selection-diagnostics) |
| 选择 Registry 存储 | [比较 SQLite、PostgreSQL 和 FoundationDB](cluster-storage_zh.md#storage-backend-choice) | [恢复 Registry 元数据](cluster-storage_zh.md#storage-restore-boundary) |
| 集成自定义服务 | [构建对应的 Conductor、Proxy 或 Telemetry 示例](extensions_zh.md#examples) | [Conductor 生命周期 Hook](extensions_zh.md#conductor-lifecycle-hooks) · [Proxy worker 扩展](extensions_zh.md#proxy-worker-extension) · [Telemetry 启动](extensions_zh.md#telemetry-bootstrap-and-extension) |
