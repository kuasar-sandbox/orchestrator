[English](node-api.md) | [简体中文](node-api_zh.md)

# 节点 HTTP API 清单

以下请求发往节点 Conductor 的 API 地址（`E2B_API_URL`）。使用租户的 `X-API-KEY` 请求头。健康检查可匿名访问。Group 操作和创建 exec 会话要求显式传入 `X-API-KEY`，其余需要鉴权的接口也接受 `Authorization: Bearer <key>`。操作已有沙箱时，路径中的 `{id}` 填该沙箱在节点上的本地 ID。

[沙箱生命周期](#sandbox-api) · [导出整个沙箱](#sandbox-export) · [Workspace 磁盘](#workspace-api) · [导出单个 Workspace](#workspace-export) · [模板构建](#build-api) · [Group 管理](#groups) · [统计和指标](#observations) · [流量保活计数](#traffic-hold) · [Exec 会话](#exec-session) · [健康检查](#health)

在 Guest 中执行命令或传输文件，请使用 [Proxy 数据入口](node-proxy_zh.md#connect-a-client)。通过集群 Router 访问时，见其[支持的请求输入与路由规则](cluster_zh.md#request-inputs)。

<a id="sandbox-api"></a>

## 沙箱与 checkpoint

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 创建沙箱 | `POST /sandboxes` | 指定 `templateID`，使用节点已准入的租户凭据。可选输入包括 `timeout`、`envVars`、`metadata` 和[配置请求头](sandbox-lifecycle_zh.md#request-configuration)。 | **201**，返回 Sandbox ID 和对应 profile 的访问令牌。节点已受理创建并持久化 `starting` 状态，Guest 继续异步启动。 |
| 查询沙箱 | `GET /sandboxes/{id}` | 传节点本地的 Sandbox ID。 | **200**，返回状态、metadata、时间信息以及已有的执行结果。 |
| 列举沙箱 | `GET /v2/sandboxes` | 可选查询参数为 `state`、`limit`、`nextToken`。默认列出该租户处于 running、pausing、paused 的沙箱。 | **200**，返回数组。将响应头 `x-next-token` 的值作为下一次请求的 `nextToken` 翻页。 |
| 连接或恢复 | `POST /sandboxes/{id}/connect` | 可选 `timeout` 以秒计。省略 `memory` 时自动选择恢复方式，`true` 要求内存快照，`false` 选择冷启动。 | **200**，返回沙箱连接信息。对于暂停的沙箱，节点已提交恢复操作，Guest 可能仍在启动。 |
| 暂停或保留 checkpoint | `POST /sandboxes/{id}/pause` | 默认捕获内存和磁盘。传 `{"memory":false}` 只捕获磁盘。传 `checkpoint:true` 保留可独立操作的 checkpoint。条件暂停使用 `ifIdle:true`，可附带 RFC 3339 时间戳 `ifIdleSince`。 | 普通暂停返回 **204**。保留 checkpoint 时返回 **200** 和 `checkpointID`，后续可用此 ID 导出或删除该 checkpoint。请求条件暂停时，沙箱忙碌会返回 **409**。 |
| 设置超时 | `POST /sandboxes/{id}/timeout` | 请求体为 `{"timeout":秒数}`，取 0 至 9223372036 的整数。 | **204**，已更新截止时间。取 0 会将截止时间设为当前时刻。 |
| 重置沙箱 | `POST /sandboxes/{id}/reset` | 传入处于 dead 状态且当前磁盘可恢复的 Sandbox ID。 | **204**，已持久化为仅含磁盘恢复来源的暂停沙箱。在此状态下重复重置也返回 **204**。 |
| 删除沙箱 | `DELETE /sandboxes/{id}` | 指定要连同其自有本地数据一起删除的沙箱。 | **204**，删除已被持久受理。物理清理完成后才可复用该 ID。 |
| 删除保留的 checkpoint | `DELETE /sandboxes/{id}/checkpoints/{checkpointID}` | 使用暂停时返回的 `checkpointID`。 | **204**，释放该 checkpoint 的配额，保留父沙箱。物理清理会保留仍在使用的文件。 |
| 导入沙箱 | `POST /sandboxes/import` | 用节点已准入且匹配的租户凭据提交 `{"token":"kmt1.…"}`。可用 `sandboxID` 指定未被占用的目标 ID，用 `memory` 选择[导入方式](sandbox-lifecycle_zh.md#import-selection)。 | **200**，返回 `sandboxID`。导入后的沙箱处于暂停态，需要运行时再调用 Connect。 |

<a id="sandbox-export"></a>

### 导出整个沙箱

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 导出沙箱 | `POST /sandboxes/{id}/export` | 导出当前暂停状态，或传 `checkpointID` 选择保留的 checkpoint。`toTemplate` 和 `keepSource` 均默认为 `false`。 | **200**，返回发布报告。`result` 为 `kmt1.` 迁移令牌，传 `toTemplate:true` 时为持久 TemplateID。报告包含 `sandboxRef`，带内存的快照另含 `snapshotRef`。 |

使用属主的 API key 和节点本地 Sandbox ID，以下请求保留当前暂停的沙箱，并取得迁移令牌。

```sh
curl --fail-with-body -X POST "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/export" \
  -H "X-API-KEY: ${E2B_API_KEY}" -H 'Content-Type: application/json' \
  -d '{"keepSource":true}'
```

以 `keepSource:false` 导出当前暂停状态并完成源端收尾后，节点受理删除该沙箱。指定 `checkpointID` 时，成功后只消费选中的 checkpoint，保留父沙箱，父沙箱可已恢复运行。同时传 `checkpointID` 和 `keepSource:true` 返回 **400**。详见[源对象保留与并发恢复规则](sandbox-lifecycle_zh.md#export-source-retention)及[响应字段](sandbox-lifecycle_zh.md#publication-and-migration)。

<a id="workspace-api"></a>

## Workspace 磁盘

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 列举 Workspace | `GET /sandboxes/{id}/workspaces` | 传入当前租户拥有的 Sandbox ID。 | **200**，返回 `workspaces` 数组，每项包含盘名、挂载路径、状态，以及可用时的容量。 |
| 接入磁盘 | `POST /sandboxes/{id}/workspaces/attach` | 用一个 `name` 查询参数指定运行中沙箱的空盘位。请求体可为 `{"disk":{}}`（默认盘）、以 `disk` 包裹的 DiskV1，或 `{"disk":{"migrationToken":"kwt1.…"}}`。 | **204**，磁盘已接入。Guest 在访问配置的路径时挂载磁盘。 |

<a id="workspace-export"></a>

### 导出一块 Workspace 磁盘

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 导出 Workspace | `POST /sandboxes/{id}/workspaces/export` | 用一个 `name` 查询参数指定暂停沙箱中已启用的盘。请求体为 JSON 对象 `{}`。 | **200**，`result` 为 `kwt1.` 磁盘迁移令牌，同时返回完整引用报告（`refs:true`、`diskRefs`、`removedRefs`）。保留源沙箱及其 checkpoint。 |

以名为 `project` 的盘为例，先同步应用写入并暂停源沙箱，再发出导出请求。

```sh
curl --fail-with-body -X POST "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/workspaces/export?name=project" \
  -H "X-API-KEY: ${E2B_API_KEY}" -H 'Content-Type: application/json' \
  -d '{}'
```

遗漏或重复传入 `name` 返回 **400**。沙箱仍在运行时，导出它已声明的 Workspace 返回 **409**。

令牌覆盖整盘，包括未映射到 Guest 挂载路径的目录。将该令牌作为 `disk.migrationToken` 即可接入同一租户另一个沙箱的空盘位。详见 [Workspace 声明、接盘和导出](sandbox-lifecycle_zh.md#workspace-storage)。

<a id="build-api"></a>

## 模板与 Build

请保存注册响应。以下路径中的 `{tid}` 为注册时的**临时 TemplateID**，`{bid}` 为同时返回的 BuildID。创建沙箱时使用 Build 达到 `ready` 后返回的**持久 TemplateID**。详见 [Build 参数与发布](node-build_zh.md#build-api)及[取消执行和删除记录](node-build_zh.md#cancel-and-delete-a-build-record)。

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 注册 Build | `POST /v3/templates` | 使用已获准的租户凭据。在注册时提交本次使用的 profile、资源、metadata、环境变量和 Builder target 等模板设置。声明 Workspace 时须显式指定 Sandbox target。 | **202**，返回 `templateID` 和 `buildID`。此时已创建记录，执行需单独触发。 |
| 获取 COPY 上传地址 | `GET /templates/{tid}/files/{hash}` | 使用已注册模板及上下文 hash，节点须已配置 `builder.files_storage`。直连持有该 Build 的节点。 | **201**，返回 `present` 和 `url`。若对象尚不存在，先向预签名 URL 发 PUT 上传，再触发 Build。 |
| 触发 Build | `POST /v2/templates/{tid}/builds/{bid}` | 使用注册时的两个 ID。指定构建来源（`fromImage` 或 `fromTemplate`）、构建步骤及适用的启动和就绪命令。用到 COPY 时先上传所需上下文。 | **202**，空响应体，表明节点已受理执行。使用原注册 ID 查询进度。 |
| 查询状态和日志 | `GET /templates/{tid}/builds/{bid}/status` | 使用原注册 ID。可选 `logsOffset` 表示已读取的日志条数。 | **200**，返回 `status`、`logs`、`logEntries` 和执行信息。达到 `ready` 后，响应中的 `templateID` 指向已发布的制品。 |
| 取消执行 | `POST /templates/{tid}/builds/{bid}/cancel` | 使用原注册 ID。省略操作参数和 Builder 请求头，无需请求体。 | 执行或清理仍在继续时返回 **202**，已完成时返回 **204**。保留 Build 记录供排查。 |
| 删除 Build 记录 | `DELETE /templates/{tid}` | 可用查询参数 `cancel=true` 同时请求取消执行和删除记录。Builder 请求头可覆盖 `cancel`。无需请求体。 | 记录已删除时返回 **204**。待完成时返回 **202**，其 `Location` 指向状态查询。若仍有执行或清理任务占用、此前也未受理删除，须请求取消，否则返回 **409**。已发布制品保留。 |
| 列出可用模板 | `GET /templates` | 使用租户凭据，直连持有模板的节点。 | **200**，返回租户可见且已就绪的模板数组，包括持久 TemplateID、BuildID、profile、target 及制品类型。 |

<a id="groups"></a>

## Group 管理

每个请求发送一个 `X-API-KEY` 请求头，Group 名称放在查询参数中。详见 [Node Group 的归属与版本规则](cluster_zh.md#node-group-persistence)。

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 列出 Group 或读取单个 Group | `GET /groups` | 省略 `group` 时分页列举，可传 `limit`（1–128）和 `cursor`。读取单个 Group 时只传 `group`。 | **200**。列表的 `groups` 包含属主可见的名称与版本，有下一页时返回 `next_cursor`。按名称读取时返回 `group`、`version` 和私有 `context`。 |
| 创建或替换 Group | `PUT /groups` | 查询参数为 `group`，请求体包含完整的 `context` 和 `expected_version`。首次创建名称传 0，更新传已读取的版本，删除后重建传删除时保留的版本。创建需要已获准的凭据对。 | **200**，返回 `group` 和 `version`。后续受理的新请求可使用已提交的上下文。 |
| 删除 Group | `DELETE /groups` | 查询参数 `group` 和 `expected_version`，后者取属主已读取的版本。 | **200**，返回 `group` 和 `version`。节点清除私有上下文，保留删除后的版本号。 |

<a id="observations"></a>

## 即时统计、累计用量与历史指标

使用节点上原 SandboxID 和属主凭据。对已暂停沙箱执行以下查询会保持暂停状态。详见[资源与流量统计](observability_zh.md#native-stats-api)、[原生用量](observability_zh.md#native-usage)和[历史指标](observability_zh.md#e2b-metrics-history)。

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 读取当前资源 | `GET /sandboxes/{id}/stats/resource` | 沙箱处于 `starting`、`running` 或 `pausing`，且负责它的运行时进程可达。暂停状态返回 **409**。 | **200**，返回生效的资源规格、可获得的宿主观测值和资源池预留量。缺失的观测字段会省略。 |
| 读取当前入站流量 | `GET /sandboxes/{id}/stats/traffic` | 需要节点 Proxy 提供流量观测。 | **200**，返回准入上限、正在等待和已连接的流量，以及可获得的空闲状态信息。 |
| 读取累计用量 | `GET /sandboxes/{id}/stats/usage` | 可选 `view=current`（默认）、`saved` 或 `history`。仅历史分页接受 `cursor` 和 `limit`（1–100）。 | **200**，返回所选视图的原生用量。历史记录有下一页时附带后续游标。 |
| 查询历史指标 | `GET /sandboxes/{id}/metrics` | 需要已注册的 Telemetry 查询服务。E2B 查询接口接受可选的 Unix 秒级时间戳 `start` 和 `end`。 | **200**，返回 E2B 指标采样数组，结果可以为空。查询服务不可用时返回 **503**。 |

<a id="traffic-hold"></a>

## 流量保活计数

工作负载可通过计数标记仍有待完成的工作，阻止空闲暂停。详见[流量保活与释放](node-proxy_zh.md#traffic-hold)。

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 读取保活计数 | `GET /sandboxes/{id}/traffic/hold` | 使用属主凭据。 | **200**，以 `{"value":n}` 返回已存计数，沙箱保持当前状态。 |
| 设置保活计数 | `PUT /sandboxes/{id}/traffic/hold` | 沙箱须在运行。请求体包含非负整数 `value`，可选 `ifMatch`。设置正值时，至少有一个已注册的流量 Proxy，且所有此类 Proxy 均已就绪并支持保活。 | **200**，返回更新后的 `value`。计数从正数降到零会重新计算空闲起始时间。`ifMatch` 不匹配时返回 **409** 和当前计数。 |

<a id="exec-session"></a>

## 原生 exec 会话

Conductor 签发令牌，客户端随后在发往 Proxy 的 CONNECT 请求中通过 `X-Access-Token` 提交令牌。详见 [exec 会话与 CONNECT](node-proxy_zh.md#exec-session-api)。

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 授权原生 exec | `POST /sandboxes/{id}/exec-sessions` | 使用属主的 `X-API-KEY`。请求体可用 `ttlSeconds` 和 `conditions` 限定令牌。目标不存在时，可用 `X-Kuasar-Migration-Token` 提供迁移令牌。 | **201**，返回 `execAccessToken`。节点可导入缺失的目标，或恢复已暂停的目标。客户端另行发起数据面请求后才执行 Guest 命令。 |

<a id="health"></a>

## 节点健康检查

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 检查 API 监听端口 | `GET /health` | 无需凭据和请求体。 | **204**，空响应体，表明 Conductor 的 HTTP 接口可达。要验证客户端能访问 Guest，请执行[部署检查](node-proxy_zh.md#connect-a-client)。 |
