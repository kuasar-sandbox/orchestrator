[English](node-api.md) | [简体中文](node-api_zh.md)

# 节点 HTTP API 清单

以下请求发往节点 Conductor 的 API 地址（`E2B_API_URL`）。使用租户的 `X-API-KEY` 请求头。健康检查可匿名访问。Group 操作和创建 exec 会话要求显式传入 `X-API-KEY`，其余需要鉴权的接口也接受 `Authorization: Bearer <key>`。操作已有沙箱时，路径中的 `{id}` 填该沙箱在节点上的本地 ID。

[沙箱生命周期](#sandbox-api) · [导出整个沙箱](#sandbox-export) · [Live Export](#live-export) · [Workspace 磁盘](#workspace-api) · [导出单个 Workspace](#workspace-export) · [导出结果](#export-results) · [模板构建](#build-api) · [Group 管理](#groups) · [统计和指标](#observations) · [流量保活计数](#traffic-hold) · [Exec 会话](#exec-session) · [健康检查](#health)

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
| 查询保留的 checkpoint | `GET /sandboxes/{id}/checkpoints` | 使用所属沙箱 ID，支持所有生命周期状态。 | **200**，返回 `{"checkpoints":[{"checkpointID":"…","memory":true}]}`；没有保留项时返回 `{"checkpoints":[]}`。不存在或不属于调用方的沙箱返回 **404**。 |
| 删除保留的 checkpoint | `DELETE /sandboxes/{id}/checkpoints/{checkpointID}` | 使用暂停时返回的 `checkpointID`。 | **204**，释放该 checkpoint 的配额，保留父沙箱。物理清理会保留仍在使用的文件。 |
| 导入沙箱 | `POST /sandboxes/import` | 用节点已准入且匹配的租户凭据提交 `{"token":"kmt1.…"}`。可用 `sandboxID` 指定未被占用的目标 ID，用 `memory` 选择[导入方式](sandbox-lifecycle_zh.md#import-selection)。 | **200**，返回 `sandboxID`。导入后的沙箱处于暂停态，需要运行时再调用 Connect。 |

Pause 返回后立即调用 Connect，节点会短暂等待旧运行实例退役。并发请求可以复用同一次恢复。退役仍未完成时，Connect 返回 **503**，可稍后重试。**200** 表示已接受请求，执行命令前仍需等待 Guest 就绪。

重复暂停已暂停的沙箱时，Pause 返回 **409** 和 `{"code":409,"message":"already paused"}`。不带迁移令牌连接不存在的沙箱时，Connect 返回 **404** 和 `{"code":404,"message":"not found"}`。请等待沙箱离开 `starting` 状态后再调用 Pause。启动期间的冲突仍返回 **409**，响应体仅含错误消息。

### Pause 结果不确定时找回 checkpointID

`Pause(checkpoint=true)` 报错、超时或响应丢失时，服务端可能已经提交保留项。可先查询持久列表，再决定重试或清理：

```sh
curl --fail-with-body "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/checkpoints" \
  -H "X-API-KEY: ${E2B_API_KEY}"
# 选择业务确认不再需要的 checkpoint 后：
curl --fail-with-body -X DELETE \
  "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/checkpoints/${CHECKPOINT_ID}" \
  -H "X-API-KEY: ${E2B_API_KEY}"
```

列表只包含已持久提交、尚未消费的保留项，按 `checkpointID` 排序。`memory:true` 表示内存快照及配对磁盘状态，`false` 表示仅磁盘捕获；普通 Pause 的恢复来源不在列表中。查询只读元数据，不恢复沙箱，也不等待 Export 或物理回收。保留项在 Resume、服务重启后仍可查询，直到被消费或随父对象删除。启用 Live 或仍有发布记录时，父对象进入删除状态后，未发布的保留项从列表消失，等待会话退出的发布保留首次标删时间 `deletingAt`。未启用 Live 且没有发布记录时，普通保留项在物理回收前仍可查询。不公开制品路径和 holder 细节。

结果是查询时刻的视图：Pause 仍在执行时，一次空列表不能证明之后不会提交，应检查沙箱状态并在操作收敛后重新查询。并发 Export/Delete 可能消费已列出的 ID，随后删除返回 **404** 时可重新对账。多个调用方应协调保留项的归属，不能因为一次 Pause 失败就删除列表里的所有 checkpoint。删除释放配额；Resume 或读者仍需要的文件会延迟到安全时回收。经集群 Router 调用时使用稳定 Sandbox ID，并携带通常的 Group、RouteKey 和 API-key Header；请求转发到节点控制 API，不唤醒 Guest。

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

如果暂停后的运行时尚未完成清理，导出会在发布前短暂等待并重新校验源。恢复沙箱可以中断等待。若重试后运行时仍未退出执行状态，节点返回 **503**，此次导出不会发布制品或消费源。

普通导出以 `keepSource:false` 导出当前暂停状态并完成源端收尾后，节点受理删除该沙箱。指定 `checkpointID` 时，成功后只消费选中的 checkpoint，保留父沙箱，父沙箱可已恢复运行。同时传 `checkpointID` 和 `keepSource:true` 返回 **400**。详见[导出结果与制品引用](#export-results)、[源对象保留与并发恢复规则](sandbox-lifecycle_zh.md#export-source-retention)及[响应字段](sandbox-lifecycle_zh.md#publication-and-migration)。

<a id="live-export"></a>
### 从保留的 checkpoint 直接启动

Live Export 允许目标节点按需读源节点的冻结版本，同时在本机后台接收。每个目标都要接收自己的副本。签发时不会向共享存储上传新制品。若签发后就要关闭源节点，请先完成普通导出。

带内存恢复建议使用低延迟链路。Guest 访问仍由源节点提供的内存页时，缺页处理可能需要等待一次网络往返。连续缺页会延迟首次握手，严重时可能超时。评估耗时请从 Import 计到第一条 Guest 命令成功。慢链路优先选普通导出。只需要磁盘内容时，可在 Import 指定 `memory:false` 冷启动，原进程状态不会恢复。

在源节点调用 `POST /sandboxes/{id}/pause`，请求体为 `{"checkpoint":true}`。从响应或 `GET /sandboxes/{id}/checkpoints` 取得 `checkpointID`。下列操作共用同一个沙箱和 checkpoint 的冻结内容、有效期与连接名额。父沙箱可以继续运行。

```sh
node-ctl export-sandbox "$sid" --live --checkpoint "$cid" --ttl 30m --max-sessions 4 --json
node-ctl export-sandbox "$sid" --live --checkpoint "$cid" --to-template --json
node-ctl workspace export "$sid" --name project --live --checkpoint "$cid" --json
```

整机 HTTP 请求为 `POST /sandboxes/{id}/export`，请求体为 `{"checkpointID":"…","live":true,"keepSource":true,"ttl":"30m","maxSessions":4}`。导出模板时再传 `toTemplate:true`。Live 整机省略 `keepSource` 时也会保留源，显式传 false 返回 **400**。与旧节点互通时请显式传 true，避免旧节点忽略 `live` 后按普通导出消费版本。单盘使用 `POST /sandboxes/{id}/workspaces/export?name=project`，请求体为 `{"checkpointID":"…","live":true}`。先检查响应中的 `live:true`、`refs:true` 和非空 `liveRefs`，再交付 `result`。

| 结果 | 目标节点如何使用 |
| --- | --- |
| `kmt1.…` | 传给 `POST /sandboxes/import` 的 `token`。导入时保存为 paused，首次 Connect 时连接来源。传 `memory:false` 只接收磁盘所需的内容。 |
| `<profile>-snp-L1.…` 或 `<profile>-sbx-L1.…` | 作为 Create 的 `templateID`。每次创建独立实例。 |
| `kwt1.…` | 作为创建新盘或向空盘位 Attach 的 `disk.migrationToken`。允许更换盘名。 |

首次省略 `ttl` 表示长期有效。续期时省略则保持原期限，指定正整数毫秒的 Go 时长只能延长。旧凭据仍按原期限使用。目标从未启动过时，可对同一个 `sandboxID` 显式 Import 同一来源、同一恢复模式的新凭据。签发不占连接名额。整机及内含盘共用一个名额，每块另行接入的盘各占一个。首次可用 `maxSessions` 调低上限，发布期间改变上限返回 **409**。满额时新连接返回 **503**。

同一检查点的 Workspace 正在上传时，仍可续期或撤回已有发布。若其他请求同时修改了该发布，可能返回 **409**。请刷新发布状态后再决定是否重试。

基于 Live SBX 增加空 Workspace 槽位时，已有磁盘保留原来的 Live 绑定，生成新的沙箱描述文件无需先下载其他盘。Attach 只核对目标槽位上尚未确认的绑定。

从 Live 模板创建的沙箱再次发布检查点时，整机令牌中的模板 ID 指向新的发布节点和冻结版本，与同一发布、同一期限下显式导出的 Live 模板一致。

首次 Connect 也可以指定 `memory:false`，只恢复磁盘。遇到网络拒连、连接交接前的外层握手超时（包括源端超时未发状态就断开）或拨号前本地凭据到期，目标可回到 `paused`，刷新凭据或恢复网络后重试。首次成功启动之前，即使普通导出已经读完数据，`liveLocalized` 仍为 `false`。之后按当前检查点和独立接入的盘判断，新增 Live 盘时需重新检查。

**下线源节点。** 先让所需的目标全部启动或接盘。用 `node-ctl withdraw-live "$sid" --checkpoint "$cid"` 或 `DELETE /sandboxes/{id}/checkpoints/{checkpointID}/live` 撤回发布。撤回和到期只阻止新连接。逐个检查目标 `GET /sandboxes/{id}` 的 `liveLocalized:true`，再检查源端 checkpoint 列表的 `liveStarting` 和 `liveSessions` 都为零。字段缺失或只看到零连接都不能证明已收齐。普通远程父层仍依赖原存储。`liveState`、`liveExpiresAt` 和 `liveMaxSessions` 描述发布状态、有限期限和上限。开放时删除版本或父沙箱返回 **409**。撤回后删除可先标记 `deleting`，保留现有读者所需内容直到释放。

建议通过原子替换安装节点本地的默认运行时。签发纯磁盘 Live 令牌时，节点仅在能监测本地文件变化时才复用摘要。监测不可用时，每次签发都会重新计算文件摘要。

**部署。** 先在所有接收节点部署兼容的 V2 读取端和 Sandboxer。升级短引用格式前先排空旧 Live 依赖。仅独立源节点需要开启监听，使用受控的加密互联网络，确保目标可达 `advertised_addr`。外层用 APISecret 认证，内层使用 Manifest key。Conductor 安装 `sandbox-live-publish@.service`，每条准入连接使用独立 systemd 实例。生成的单元通过 `/bin/sh` 在启动 `node-ctl` 前用 `/dev/null` 预留文件描述符 3 和 4。若设置 `units.install=false`，请采用与生成模板一致的 `ExecStart`。两次 exec 均保持 systemd 主进程 PID 不变。握手超时只约束外层连接与交接。监听和普通整机 V2 签发开关均默认关闭，可分别启用。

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

## Workspace 磁盘

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 列举 Workspace | `GET /sandboxes/{id}/workspaces` | 传入当前租户拥有的 Sandbox ID。沙箱须处于 running 或 paused；其他生命周期状态或磁盘状态暂不可读时返回 **503**。 | **200**，返回 `workspaces` 数组，每项包含 `name`、`mounts`、`state`（`unattached`、`attaching` 或 `attached`）及可选的 `sizeBytes`（磁盘容量，单位字节）。 |
| 接入磁盘 | `POST /sandboxes/{id}/workspaces/attach` | 用一个 `name` 查询参数指定运行中沙箱的空盘位。请求体可为 `{"disk":{}}`（默认盘）、以 `disk` 包裹的 DiskV1，或 `{"disk":{"migrationToken":"kwt1.…"}}`。 | **204**，磁盘已接入。Guest 在访问配置的路径时挂载磁盘。 |

响应示例：

```json
{
  "workspaces": [
    {"name":"project","mounts":[{"path":"/data","subpath":"src"}],"state":"attached","sizeBytes":8589934592}
  ]
}
```

`sizeBytes` 表示磁盘容量，不是文件系统已用/可用空间、已分配块数、宿主机活动数据量或共享存储快照占用。该接口不提供这些用量指标。Guest 文件系统占用应使用[原生 usage](observability_zh.md#workspace-filesystem-usage)读取；它按磁盘顺序报告受管理文件系统，不按 Workspace 名称报告。按 Workspace 统计的宿主机活动 diffstore 字节数和共享存储快照层字节数均未开放。`node-ctl workspace list` 输出的 `BYTES` 列也是同一容量值。

<a id="workspace-export"></a>

### 导出一块 Workspace 磁盘

| 操作 | 方法与路径 | 请求与前置条件 | 成功响应与影响 |
| --- | --- | --- | --- |
| 导出 Workspace | `POST /sandboxes/{id}/workspaces/export` | 用一个 `name` 查询参数选盘。传 `{}` 导出当前暂停来源的盘，或传 `{"checkpointID":"…"}` 按捕获时的名称只读导出保留版本中的盘。父沙箱恢复运行后仍可导出保留版本。 | **200**，`result` 为 `kwt1.` 磁盘迁移令牌，同时返回完整引用报告（`refs:true`、`diskRefs`、`removedRefs`）。保留源沙箱及其 checkpoint。 |

以名为 `project` 的盘为例，先同步应用写入并暂停源沙箱，再发出导出请求。

```sh
curl --fail-with-body -X POST "${E2B_API_URL}/sandboxes/${SANDBOX_ID}/workspaces/export?name=project" \
  -H "X-API-KEY: ${E2B_API_KEY}" -H 'Content-Type: application/json' \
  -d '{}'
```

遗漏或重复传入 `name` 返回 **400**。沙箱仍在运行时，导出它已声明的 Workspace 返回 **409**。

令牌覆盖整盘，包括未映射到 Guest 挂载路径的目录。将该令牌作为 `disk.migrationToken` 即可接入同一租户另一个沙箱的空盘位。详见[磁盘令牌与引用字段](#workspace-migration-token)及 [Workspace 声明、接盘和导出](sandbox-lifecycle_zh.md#workspace-storage)。

<a id="export-results"></a>

## 导出结果与制品引用

两个导出接口均返回 JSON 对象。保存完整的 `result` 字符串，在接收端原样传入对应接口。磁盘和内存内容保存在已发布的制品中，接收节点需要能读取这些制品。

| 要完成的操作 | 保存哪个结果 | 接收端如何使用 |
| --- | --- | --- |
| 迁移沙箱，保留实例身份 | [沙箱迁移令牌](#sandbox-migration-token)（`kmt1.…`） | 向 `POST /sandboxes/import` 提交 `{"token":"<result>"}`。导入后沙箱处于暂停态。 |
| 从导出状态创建另一个沙箱 | [持久 TemplateID](#export-template-id)，整机导出时设置 `toTemplate:true` | 向 `POST /sandboxes` 提交 `{"templateID":"<result>"}`。新实例使用自己的身份和生命周期。 |
| 把一块 Workspace 磁盘交给另一个沙箱 | [磁盘迁移令牌](#workspace-migration-token)（`kwt1.…`） | 在同一租户下选择运行中的接收沙箱，向 `POST /sandboxes/{id}/workspaces/attach?name=project` 提交 `{"disk":{"migrationToken":"<result>"}}`。`name` 选中接收方的空盘位。 |

导出当前暂停状态时，`toTemplate` 选择返回值，`keepSource` 控制成功收尾后是否保留源沙箱。要保留原沙箱，同时从这一状态创建新实例，导出请求传 `{"toTemplate":true,"keepSource":true}`，再用返回的 TemplateID 调用 Create。

**令牌编码。** 两种迁移令牌都以文本前缀（`kmt1.` 或 `kwt1.`）开头，后面是无填充 Base64URL，编码的内容依次为 12 字节随机 nonce、AES-256-GCM 密文和 16 字节认证标签。两种格式使用不同的密钥派生方式，完整令牌的大小上限均为 512 KiB。客户端原样传递令牌即可，租户根密钥由节点使用。

<a id="sandbox-migration-token"></a>

### 沙箱迁移令牌保留哪些信息

节点将下列字段写入版本为 1 的 JSON 记录并加密。`env`、`metadata`、`idleTimeout`、`autoReset` 可以省略，其余字段均须存在。显式传入 JSON `null` 会导致令牌校验失败。

| 字段 | 含义 |
| --- | --- |
| `v`、`nodeSandboxID`、`stableID` | 格式版本、源节点上的本地 ID、实例的稳定身份。导入时可以另选本地 ID，`stableID` 保留。 |
| `templateID`、`profile`、`runtimeDigest` | 源沙箱最初使用的模板、运行配置类型，以及导出时源节点默认 runtime 的摘要。恢复内存时，目标节点检查[所选快照要求的 runtime](sandbox-lifecycle_zh.md#import-selection)。 |
| `resumeSourceKind`、`resumeSourceRef`、`resumeSandboxRef` | 本次导出选中的恢复状态。各字段对应的制品见下表。 |
| `createdUnix`、`deadlineUnix`、`idleTimeout`、`autoPauseMemory`、`autoReset` | 沙箱创建时间、原生命周期截止时间、空闲超时和自动暂停、重置策略。 |
| `env`、`metadata` | 应用环境变量和可迁移的元数据。 |
| `apiSecretFingerprint`、`manifestKeyFingerprint` | 接收节点用已准入的租户凭据对核验这两个指纹。租户根密钥保存在节点侧。 |
| `serviceSecret`、`envdAccessToken`、`trafficAccessToken`、`forwardAccessToken` | 随实例保留的服务凭据。`bare` 模式下 envd 和 traffic 两个令牌字段为空字符串。 |

**E** 是保存磁盘状态与配置的沙箱制品，**S** 是有配对 E 的内存快照。迁移令牌和持久 TemplateID 都引用本次选中的制品。传入 `checkpointID` 时使用该 checkpoint 的制品，令牌里的实例元数据仍取自导出时的父沙箱。

| 导出的状态 | 迁移令牌中的恢复字段 | 持久 TemplateID 编码的根引用 | HTTP 响应中的独立字段 |
| --- | --- | --- | --- |
| 磁盘与配置（E） | `resumeSourceKind="sandbox"`、`resumeSourceRef=E`、`resumeSandboxRef=""` | `sbx` 编码 E | `sandboxRef=E` |
| 内存快照与配对磁盘（S/E） | `resumeSourceKind="snapshot"`、`resumeSourceRef=S`、`resumeSandboxRef=E` | `snp` 只编码 S | `snapshotRef=S` 和 `sandboxRef=E` |

导入带内存的迁移令牌时，传 `memory:false` 可选择配对的 E 冷启动。整机导出的发布报告在 `refs:true` 时返回 `sandboxRefs` 和 `removedRefs`，带内存时另有 `snapshotRefs`。`refs:false` 表示完整依赖关系未知，响应仍返回 `result` 和上表的根引用，并省略这些列表。详见[发布报告](sandbox-lifecycle_zh.md#publication-and-migration)。

<a id="export-template-id"></a>

### 如何读取持久 TemplateID

格式为 `<profile>-<kind>-<base64url(ref)>`。`profile` 为 `e2b` 或 `bare`。按无填充 Base64URL 解码最后一段，即得到一个规范的可移植根引用，例如 `manifest://` 引用或带具名存储位置的文件引用。整机导出产生 `sbx` 或 `snp`，Build 还可以产生 `img`。只要引用的制品和对应凭据可用，就可以继续使用该 ID 创建沙箱。详见[模板 ID 与制品引用](node-build_zh.md#artifact-identity)。

<a id="workspace-migration-token"></a>

### Workspace 迁移令牌保留哪些信息

加密的 JSON 是一个 `DiskV1` 对象。下面是一块 8 GiB 磁盘的示例，含最新层和一个父层。`size` 为逻辑容量，单位是字节。`base_from_refs` 从近到远列出更老的依赖层，单层磁盘可省略该字段。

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

接收沙箱自行指定盘名和 Guest 挂载路径。HTTP 响应将 `refs:true`、`diskRefs`、`removedRefs` 与 `result` 并列返回。上例中的 `diskRefs` 会把 `a…` 父层列在 `b…` 最新层之前，因为它按引用排序并去重。接盘时使用令牌内保存的层序。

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
