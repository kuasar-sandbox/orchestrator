[English](extensions.md) | [简体中文](extensions_zh.md)

<a id="overview"></a>

# 应用扩展

通过公共 Go API 构建自定义 Conductor、Proxy 或 Telemetry 应用。静态 bootstrap/配置、对象源、生命周期 Hook 与请求 wrapper 是不同扩展边界。先运行完整示例，再阅读实现边界的契约。

Conductor、独立 Proxy 和 Telemetry 支持静态链接的运行期扩展，使部署能在进程内集成而不必长期维护 fork。扩展是编入 xconductor、xproxy 或 xtelemetry 的受信代码，共享 core 的地址空间、UID、生命周期、文件系统及网络权限。API 组织 ownership 与并发，不构成安全沙箱。

每个 Conductor/Telemetry/Proxy master 进程持有一个扩展对象，每个 Proxy worker epoch 新建一个对象。框架不在运行期发现或加载插件，不维护扩展 registry，不设 priority、DI container 或 URL namespace。私有项目可在各角色单一对象后自行组合模块。

**阅读路径：** [运行示例](#examples) · [配置 API](#public-configuration-entry-points) · [Conductor App](#conductor-bootstrap) · [Proxy App](#proxy-bootstrap) · [Telemetry App](#telemetry-bootstrap-and-extension) · [对象源](#conductor-object-sources) · [Hook](#conductor-lifecycle-hooks)

## 选择配置或自定义应用

优先使用内置服务及其文档配置。节点资源池、原生 egress、Group 维护、guest systemd 启动与 Telemetry 后端都不要求自定义 App。只有需要现有配置无法表达的可信进程内材料 provider、生命周期集成、对象观测或 HTTP wrapper 时，才使用本扩展边界。

按部署使用的同一 orchestrator revision 构建并运行对应示例。安装受保护的 executable，通过角色配置选择它，验证完整配置，并继续使用 `node-ctl <role> serve` 启动。自定义二进制参与这一 bootstrap，不是另外手工启动的替代 CLI。启动后同时验证普通客户端流程及定制行为。

<a id="examples"></a>

## 可运行示例

| 示例和构建步骤 | 角色配置中的可执行文件路径 | 扩展的执行时机 |
| --- | --- | --- |
| [Conductor](../examples/custom-conductor/README_zh.md) | `paths.conductor_executable` | 在服务启动时提供配置和材料，按操作运行生命周期 Hook |
| [Proxy](../examples/custom-proxy/README_zh.md) | `paths.proxy_executable` | 在 master 集成路由源，在各 worker 处理请求 |
| [Telemetry](../examples/custom-telemetry/README_zh.md) | `paths.telemetry_executable` | 在启动时注册 Collector 组件或查询扩展 |

<a id="component-bootstrap-and-process-local-material"></a>

## 组件 bootstrap 与进程内材料

<a id="public-configuration-entry-points"></a>

### 公共配置入口

公共 `config` 包为三个角色提供对应的加载、解码和最终校验入口。

| 角色 | 按序加载文件 | 解码输入流 | 校验最终声明 |
| --- | --- | --- | --- |
| Conductor | `LoadConductor` | `DecodeConductor` | `ValidateConductorFinal` |
| Proxy | `LoadProxy` | `DecodeProxy` | `ValidateProxyFinal` |
| Telemetry | `LoadTelemetry` | `DecodeTelemetry` | `ValidateTelemetryFinal` |

向相应的 `Load` 函数传入 `PATH[:OVERLAY...]`。单个路径直接进入解码器。多个路径各提供一个 YAML 文档，先解析各文件内部的 merge key，再按顺序覆盖；后续层的映射值为 null 时删除该键。合并结果只经过一次角色解码器。直接调用 `Decode(io.Reader)` 时，输入为单个严格解码的文档。直接输入、多文件的输入总量和合并后输出分别受 4 MiB 上限约束。详见[配置文件加载规则](node_zh.md#configuration-files)。

初次解码应用默认值并校验已提供的声明。自定义 App 可以在 `Configure` 中补全允许的字段。最终校验检查完整声明，不再应用默认值，也不调用材料 provider。可执行文件与材料的解析由下文各角色的启动流程负责。

`(*Conductor).Clone() *Conductor`、`(*Proxy).Clone() *Proxy` 深拷贝声明并保持 nil;
两者都有 `ParkTimeoutDur() time.Duration`。`(*ResourceAllocatable).SetMemory(string)`
标记显式内存值;`InheritMemory()` 恢复 nil,表示继承默认值/裁剪,不同于显式填写 `256MiB`。
字段语义由 [Node](node_zh.md)、[Build](node-build_zh.md)、[Proxy](node-proxy_zh.md) 与
[资源策略](node-resource_zh.md) 维护;导出类型/helper 见 [config](../config/config.go)。

`app/conductor` 和 `app/proxy` 重新导出各自 `app/*/extension` 叶包的主要类型、常量和 sentinel。
可选的 Proxy 结束接口 `Shutdown` 仍位于 `app/proxy/extension`，没有 `proxy.Shutdown` alias。
两种 import 入口都属于公共 API，无需导入 internal 包。两个 App 包均提供
`New(Hooks) *App`、`(*App).Run() error`、`(*App).RunContext(context.Context) error`,
生命周期见下文。`Runtime.MarshalJSON() ([]byte, error)` 与
`(*Runtime).UnmarshalJSON([]byte) error` 始终拒绝序列化/反序列化。

<a id="conductor-bootstrap"></a>

## Conductor bootstrap

运维入口保持不变：`node-ctl conductor serve --config ...` 先做环境无关的严格解析、默认化和
declarative validation。`paths.conductor_executable` 为空时 node-ctl 显式 final validate 并在
runtime resolution 解析 key/TLS/credential 材料；非空时 node-ctl 打开 protected absolute
executable，依据该 FD 校验 runtime owner/mode/file identity，并通过 `/proc/self/fd` 执行同一文件，
不在校验后重新解析可替换的 pathname；sealed bootstrap 同时记录该已打开文件的 device/inode，
xconductor 只将它与 `/proc/self/exe` 比较，部署期间 pathname 被替换或删除不会改变已验证身份。
随后 node-ctl 用 `exec` 原地替换为 xconductor。
bootstrap 环境变量只含 FD 编号；配置正文/摘要在 memfd 中，FD 禁止 write/grow/shrink 并
最终 seal。xconductor 直接运行、bootstrap 缺失/截断/超限/version/digest/component 不匹配
均 fail closed。这个交接用于进程组织和防误用，不宣称抵抗同 UID 恶意进程。

custom main 只需要公共包；完整可编译版本见 `examples/custom-conductor`：

```go
app := conductor.New(conductor.Hooks{
    Configure: func(ctx context.Context, cfg *conductor.Config, rt *conductor.Runtime) error {
        // 替换/调整 declarative Config；绑定启动期 Runtime provider。
        rt.Extension = myExtension
        return nil
    },
})
if err := app.Run(); err != nil {
    log.Fatal(err)
}
```

`New` 无副作用，`Run` one-shot 并处理 SIGINT/SIGTERM；托管方可用 `RunContext`。App 不调用
`os.Exit`。执行顺序固定为：decode bootstrap → clone Config → `Configure` exactly once →
校验 `paths.conductor_executable` 未改变 → final declarative validation → 再 clone/freeze →
解析 Runtime 材料 → 启动共享 conductor core。Configure、启动期 material provider 或 final-validation 失败时尚未打开
durable store、listener、systemd launcher/unit 或 node-link。Hook 可整体替换 Config，但必须
恢复最初冻结的 executable；Hook 后不会重新应用默认值。

`App` 必须由 `conductor.New` 构造；零值或 nil receiver 的 `Run` / `RunContext` 在安装 signal
handler、读取 bootstrap FD 或启动 goroutine 之前返回明确错误。`node-ctl config conductor`
只做 declarative/bootstrap 与 executable metadata 诊断，不执行 custom App/provider，也不以
诊断进程 EUID 代替实际 service owner policy；custom 模式明确提示 runtime owner 与 final
validation 均延后到 component startup。

`Config` 只含可序列化声明；`Runtime` 是禁止 JSON 序列化的进程对象，开放 logger、
TLS material、AES-256 ordered key set、builder files-storage neutral credentials provider，
以及一个可信、静态编译的 `Extension`。
TLS provider 返回 DER certificate chain、`crypto.Signer` 与 root/client CA pool，不能返回任意
`*tls.Config`；最低 TLS 版本、ALPN、mTLS/client verification 仍由 core 固定。TLS 与 encryption
provider 在启动时解析。Object-store credential 还会按下文所述按需刷新;这是请求路径上的工作,
不是仅在后台执行的回调。provider 非 nil 即为权威来源,
任何错误都不回退文件、环境或静态 credential。V1 不支持配置或 TLS/encryption material 热更新。

Extension 的 `Start(ctx, Host)` 在 store/launcher/core 构造后、InstallUnits/reconcile/pool/
node-link/listener 之前恰好调用一次；失败会中止启动，`ctx` 取消通知 Extension 自有 goroutine
退出。`Host` 提供 Sandbox/Build `Get+Watch` 非秘密深拷贝视图。Watch 使用
`sync_begin → snapshot → sync_end → live` generation；慢 watcher 只使自己的 generation
失效并自动 full resync，不保证观察每个中间变化，也不是 durable audit。详细的对象源与回调契约在下文定义。

同一 Extension 可选实现 `SandboxHook`、`BuildHook` 与 `APIWrapper`；这些能力只在 Start
成功后检查一次并冻结。生命周期 Hook 在认证后、本次新准入操作的执行副作用前调用;
强制 ownership cleanup 可能先执行或绕过 Hook(例如 Resume 先清理旧 paused owner)。回调采用“锁内捕获 precondition → 锁外 Hook → 锁内权威重读/重验 → commit”。普通显式
Delete 可拒绝，TTL/rollback/reconcile/shutdown 等 mandatory cleanup 永远绕过 Hook。
Build Register Hook 位于 capacity transaction 前，Trigger Hook 位于最终 registry credential
解析和 registered→waiting CAS 前；waiting→building claim 无 Hook。cluster BuildRegister 的
exact replay 不重复执行可变 Hook。`APIWrapper` 可增加、改写或覆盖任意 core API route；同一
wrapped handler 同时服务公网 API 与 config-socket API fallback，config-socket internal route
不经过它。Hook 的 `ErrRejected` 映射固定 policy rejection，其他错误映射固定 503，不回显私有
细节。

xconductor 从 bootstrap 得到最初 node-ctl 的精确路径。生成的 runner/builder systemd unit
仍执行该 node-ctl；`sandbox-ctl`、`connector-ctl`、`flatten-ctl`、`manifest-ctl` 的相邻目录
解析也以 node-ctl 发行目录为准，不以 xconductor 目录为准。custom component 与 node-ctl
必须来自兼容版本。该 API 不开放 store/launcher/vswitch/orch/Router；API 只以
`http.Handler` next 形式交给可信 wrapper，不暴露 internal 类型。它不引入 Go plugin、运行时
发现,全局 registry,动态 middleware 注册或 DI container.conductor 始终只服务 control API.

Conductor 的精确公共材料接口见 [app/conductor](../app/conductor/conductor.go):

| 类型 | 字段或方法 |
|---|---|
| `Config` | `config.Conductor` 的 alias |
| `Runtime` | `Logger *slog.Logger`, `TLS TLSMaterialProvider`, `EncryptionKeys EncryptionKeyProvider`, `ObjectStoreCredentials ObjectStoreCredentialsProvider`, `Extension extension.Extension` |
| `TLSMaterial` | `CertificateChain [][]byte`, `PrivateKey crypto.Signer`, `RootCAs *x509.CertPool`, `ClientCAs *x509.CertPool` |
| `TLSMaterialProvider` | `TLSMaterial(context.Context, TLSPurpose) (TLSMaterial, error)` |
| `EncryptionKeyProvider` | `EncryptionKeys(context.Context) ([][]byte, error)` |
| `ObjectStoreCredentials` | `AccessKeyID`, `SecretAccessKey`, `SessionToken` 为 string;另有 `Expires time.Time`, `CanExpire bool` |
| `ObjectStoreCredentialsProvider` | `RetrieveObjectStoreCredentials(context.Context) (ObjectStoreCredentials, error)` |

`TLSMaterialProviderFunc`、`EncryptionKeyProviderFunc`、`ObjectStoreCredentialsProviderFunc`
把相同参数/返回值签名的函数适配成对应 provider。先解析 `TLSPurposeAPI = "api"`;
只有 `Cluster.NodeLink.Endpoint` 非空才解析 `TLSPurposeNodeLinkClient = "node-link-client"`。
证书链为 leaf-first DER,signer 须匹配,chain 与 signer 必须成对提供;空材料关闭该用途 TLS。
API `ClientCAs` 要求 server certificate 并启用必须通过验证的客户端证书;
node-link 使用 `RootCAs`。Core 固定最低 TLS 1.2 与 ALPN(API 为 `h2`/`http/1.1`,node-link 为 `h2`)。

加密 provider 必须返回非空、有序的原始 32-byte AES key 集。索引零用于加密新记录,
key 集支持解密此前记录;进程加密 key 集与租户凭据分发表更新是不同概念。
自定义 object-store provider 要求已配置 `Builder.FilesStorage`、非空 access/secret key;
`CanExpire` 为 true 时 `Expires` 必须非零且在未来。Core 启动前预取一次。
此后,Build 的 S3 presign 或 HEAD 操作需要更新凭据时,AWS SDK credentials cache 会调用该 provider;
刷新可以阻塞该操作或使其失败。实现须考虑请求延迟,不能假定回调只在启动时执行。
错误不得回退 YAML 或环境默认凭据链。参见拥有该行为的 [filestore adapter](../internal/filestore/filestore.go)。

<a id="conductor-object-sources"></a>

### Conductor 对象源

单点读取与 Watch 的精确签名为:

```go
type SandboxSource interface {
    Get(context.Context, string) (SandboxView, bool, error)
    Watch(context.Context, func(SandboxEvent) error) error
}
type BuildSource interface {
    Get(context.Context, string) (BuildView, bool, error)
    Watch(context.Context, func(BuildEvent) error) error
}
```

对象不存在时返回 `false, nil`;nil Watch callback 非法。Event 含 `Generation uint64`、
typed `Kind`、`SandboxID`/`BuildID string` 与 `View *SandboxView`/`*BuildView`;
`BuildEvent` 另含 `Reason string`。Sandbox Delete 可缺少 View,Build Upsert/Remove 均携带 View。
完整非秘密字段定义见 [SandboxView 与枚举](../app/conductor/extension/sandbox.go) 和
[BuildView、BuildResources、BuildOptions](../app/conductor/extension/build.go)。BuildView 包含
不可变 resources、requested Builder target、source/steps/commands、注册/排队/执行时间、
当前 RunID/claim/phase/network, cluster group 和凭据指纹. 两类 source 都不暴露
原始凭据、MMDS secret value 或可变 core 对象;下述快照/收敛规则适用于每个字段。

在启动期 `Configure` hook 中设置 `conductor.Runtime.Extension`。该对象实现稳定的基本契约：

```go
type Extension interface {
    Start(context.Context, Host) error
}

type Host interface {
    Sandboxes() SandboxSource
    Builds() BuildSource
    Stats() StatsReader
}
```

`Start` 在 store、launcher 和 conductor core 已创建后精确调用一次，但先于安装 systemd unit、持久状态对账、启动 pool/node-link 以及暴露外部 listener。返回错误会终止启动，并关闭已创建的资源。传入 context 的取消通知扩展自行启动的 goroutine 退出；`Start` 不应等待这些长期运行的 goroutine。

`Start` 成功后，Conductor 对同一对象仅检查一次可选 `SandboxHook`、`BuildHook` 和 `APIWrapper` 能力，结果在进程生命期内冻结。这些接口不是注册机制，不能在运行中安装、替换或重排。

`SandboxSource`、`BuildSource` 各提供单点 `Get` 和回调式 `Watch`。返回视图是独立深拷贝，包含丰富的持久和运行状态以及不可逆凭据指纹，省略原始凭据、access token、沙箱环境变量值、MMDS secret 值和 Build cleanup/runtime-prepare 内部数据。这是在日常事件中减少敏感数据及误日志，不限制受信进程内代码原本能访问的内容。

`SandboxView` 直接暴露 typed lifecycle 投影：`ResumeSourceKind`、`ResumeSourceRef`、`ResumeSandboxRef`、`ArtifactLocation`、`AutoPauseMemory`、`LaunchMode`。`ArtifactLocation` 与 E/S 类型正交；running 行也可能保留 source 以持有节点本地工件。`LaunchMode` 仅在 starting 时非空，它是已持久化、已解析的启动决定，不是请求该行为的 trigger。内部 `deleting` 表示持久 cleanup ownership，绝不是路由或激活状态；core finalizer 完成前，它保留 exact runner、RunDir、BaseDir。网络 tuple 在 allocation fence 下 connector Detach 和持久清除均成功前保持原值；清除操作原子移除全部四个网络字段。

`SandboxSource.Watch` 覆盖全部持久 Sandbox 行。`BuildSource.Watch` 覆盖当前 registered、waiting、building、ready 集合；live 转入 error 时发出包含最终视图与原因的 `BuildRemove`。这个 removal 不是持久事件：重同步后，失败 Build 只是缺席于当前集合，`BuildSource.Get` 仍能读取其持久 error 行。

`SandboxView` 保留 `IdleTimeout *int64` 的 nil（关闭）/0（立即）区别，并投影 `AutoReset`、`DeadUnix`、`AutoResetError` 与 pause/resource obligation 信息；每次读取和回调仍独立 deep-copy。

<a id="watch-generations"></a>

#### Watch 代际

Watch 是最终收敛的状态流，不是持久事件日志：

1. `sync_begin` 开启一代。
2. 快照 `upsert` 按稳定顺序枚举持久行。
3. `sync_end` 标记这一代完整快照。
4. 后续 live 对象事件按发布顺序交付。

Core 先订阅，再查询 SQLite 快照，避免修改永久落入 snapshot/live 边界空隙。每个订阅者有自己的有界队列；滞后、溢出或 source generation 失效只会放弃该订阅者的一代，自动重新发起 `sync_begin` 与完整快照。没有 `sync_end` 的一代不完整，绝不能替换消费者的权威状态。

消费者使用最新完整 generation 替换本地状态，再应用其 live 事件。允许重复，不保证看到所有中间变化，但后续 full resync 会收敛到持久状态。回调在调用 `Watch` 的 goroutine 中串行运行，不在 core commit 线程执行。回调返回错误会停止 Watch 并返回该错误；context 取消返回 `ctx.Err()`。

不能用 Watch 实施审计、计费或 exactly-once 交付；这些需求需要另行设计持久 outbox。

显式删除一旦成功持久进入 deleting，就从 node cache 移除 Sandbox 并发布 route delete。该事件仅撤销投影，不证明 unit、网络、目录或数据库行已经 finalize。Conductor 对象源只有在 exact 本地 cleanup 与 hard delete 完成后才发出终态 Sandbox removal。因此启动时快照可能包含等待 cleanup 的 deleting 视图，其网络 tuple 可能仍待清理，也可能已经清除。扩展只能将其视作诊断状态，不得尝试恢复、路由或独立清理它。

对路由消费者而言，live delete 和重新连接后的完整快照中缺席，都会撤销旧投影。持久本地清理独立于这两条路由收敛路径，从保留的行继续执行。

`Host.Stats()` 提供与公开 stats API 和 telemetry plugin 共用的有界原生 section Reader. 静态链接的 conductor extension 调用它的 `ReadStats(ctx, StatsRequest)` 方法. `StatsRequest` 选择精确 SandboxID、resource/traffic/usage section 及可选原生 usage view/cursor/limit; `SandboxStats` 包含各 section 原样 body 和仅作关联的 StableID. 此可信进程内入口不收集 API key、不唤醒 guest、不采样. 它执行同样的 64 对象、八个并发读取、五秒和 4 MiB 上限. 不要在 Watch callback 内执行慢读取; 应保留 Host, 在独立可取消任务中读取. 参见[Node 原生 usage](observability_zh.md#native-usage)和[原生 batch 合同](observability_zh.md#native-stats-batches)及[公共类型](../app/conductor/extension/stats.go). Start 期间及 core reconciliation/provider 装配完成之前, 读取立即返回 unavailable, 不阻塞 extension 启动, 也不暴露尚未配置完成的来源. 启动后使用同一领域 Reader.

<a id="conductor-lifecycle-hooks"></a>

### Conductor 生命周期 Hook

Create 身份在 Hook 前已选定，`SandboxOperation.SandboxID` 不可变；把 `kuasar-sandbox.identity` 重新加入已清理的可变 metadata 会被拒绝。完整契约见 [Node Create 身份](sandbox-lifecycle_zh.md#create-identity)。

扩展可在公共的、按操作区分的副本上实现以下一个或两个准入回调：

```go
type SandboxHook interface {
    PrepareSandbox(context.Context, *SandboxOperation) error
}

type BuildHook interface {
    PrepareBuild(context.Context, *BuildOperation) error
}
```

operation 是独立可变副本，精确有一个 request 字段非 nil。`ID`、`Kind`、`Origin`、`SandboxID` 或 `BuildID` 和已分配的协议身份仍由 core 持有。Conductor 拒绝对 envelope 的修改，再对每个可变字段重新归一化和验证。存在 `Current` 时，它与对象源返回的非秘密深拷贝投影相同。

公共 [Sandbox request 类型与枚举](../app/conductor/extension/sandbox_hook.go) 定义完整输入:

| Request | 字段与约束 |
|---|---|
| `SandboxCreateRequest` | `TemplateID string`、不可变 `Profile Profile`、`TimeoutSeconds int`、`Metadata`/`Env map[string]string`、`Secure bool`、`AutoPauseMemory *bool`、`IdleTimeout *int64`、`AutoReset bool`、`MMDS *string`。IdleTimeout 的 nil 关闭、0 立即，正值为整数秒；Create Hook 可调整这些策略，核心重新校验最终值。MMDS 保留顶层输入 presence；请求可含秘密或凭据，不作为非秘密对象投影记录日志 |
| `SandboxPauseRequest` | `CaptureKind CaptureKind`（`snapshot`/`sandbox`）、`Checkpoint bool`、`IfIdle bool` 和 `IfIdleSince *time.Time` 均由核心拥有，Hook 不得修改、删除或通过指针改写。`CheckpointMergeRef`/`CheckpointDropCaches *bool` 可调整；nil 继承 Sandbox/node policy |
| `SandboxResumeRequest` | `RequestedDeadlineUnix *int64`,nil 使用 core resume-deadline policy;不可变 `Mode ResumeMode`(`auto`/`memory`/`cold`) 与 `Trigger ResumeTrigger`(`connect`/`wake`/`route`/`exec`/`exec-session`) |
| `SandboxDeleteRequest` | `Reason string` 仅诊断,修改不改变 cleanup 行为 |

直连 Create 可在不可变 profile 内更改模板;canonical cluster Create 必须保留模板及 cluster metadata,
并让顶层 `MMDS` 保持 nil,不因此取得直连 Create 的覆盖权限。Create 在 Hook 前把
`checkpoint.max_checkpoints` 解析为 core-owned 配额；Hook 的 checkpoint metadata 仅保留 `merge_ref`/`drop_caches` 缺省，不能重新加入配额。

Sandbox 操作准入位置如下：

- `create`：调用方鉴权、严格解析、初步模板解析、metadata 归一化与 ID 分配之后；launch claim、持久 starting、目录、network attach、路由发布和 runner 分配之前。Hook 可改模板引用、timeout、metadata、environment、secure 及支持的请求 MMDS 输入，也可改 `AutoPauseMemory`、`IdleTimeout` 与 `AutoReset`；最终模板需重新解析，并保留 core-owned profile。
- `pause`：捕获 ownership、running incarnation 和 checkpoint 前置条件之后，快照或持久状态修改之前。Hook 可改本次动作的 merge-ref/drop-cache 策略；`CaptureKind` 可观察但由 core 持有，不能修改。
- `resume`：仅用于 API Connect、Proxy Wake、native exec 和 canonical cluster command 共用的真实 paused → starting 准入。running/starting 的幂等 join 不调用 Hook。Hook 可改请求 deadline；`Mode` 和 `Trigger` 可观察但由 core 持有。
- `delete`：仅普通显式 API Delete 或 canonical cluster Delete，可拒绝该请求。失败 create/resume 的回滚、对账、shutdown、恢复和其他强制 cleanup 不调用 Hook，不能被扩展可用性阻止。

Build `register` 在解析调用方身份与 ID 后、registration capacity 事务前运行。可以改 `Names`、`Aliases`、`Profile`、`Resources`、`Metadata`(含 routes-only MMDS 声明)、`Env` 和受支持的 `Builder` options;`BuildID`、`TemplateID` 保持 core-owned。不存在可变请求 `kind`:终态 `BuildKind`(`img`/`sbx`/`snp`) 只在成功时推导,此前为空。原始 MMDS secret、registry credentials 和 pull token 不复制到 operation。Core 在 Hook 后把保留的初始 MMDS 值重新绑定到最终 routes 声明，再解析 registry 凭据。Canonical cluster BuildRegister 仅在新 ownership 时调用 Hook。对已持久 BuildID 的精确重放验证原始 tenant-keyed 请求身份和凭据指纹，不重复调用可变 Hook，因此后续策略变化不会破坏丢失 ACK 后的重放。`Secure` 不再是 Build Hook 输入；内部历史 secure 值只保留作注册状态和重放身份。

`Register.Resources` 是注册执行向量的唯一权威(`CPU` 为 milli-CPU,`Memory`/`Storage` 为 bytes)。
Hook 必须让 `Builder.Resources` 保持 nil;重新引入重复权威会被拒绝。
可变 Builder 控制为 `Target *BuildTarget {Kind BuildTargetKind; Memory bool}`、
`Referer *BuildRefererOptions {Enabled, Writeback *bool}`、`Registry *BuildRegistryOptions`,
后者的 `TLS *BuildRegistryTLSOptions` 含 `CABundlePEM string` 与 `InsecureSkipVerify bool`。
Target kind 是 `image` 或 `sandbox`;nil 按最终 effective start/ready 自动解析,
不是按任意配置是否存在推导,见 [Build target 契约](node-build_zh.md#request-scoped-builder-input)。

公共 [Build request 类型](../app/conductor/extension/build_hook.go) 中,`BuildTriggerRequest` 包含
`FromImage`、`FromTemplate`、`StartCommand`、`ReadyCommand` string,`Steps []BuildStep` 与
`ResourceAssertion BuildResourcePatch`。每个 [BuildStep](../app/conductor/extension/build.go) 包含
`Type string`、`Args []string`、`FilesHash string`、`Force bool`。
`BuildResourcePatch` 的 `CPU`、`Memory`、`Storage` 均为 `*int64`,单位与注册 execution vector 相同;
nil leaf 不作断言,显式 leaf 必须等于不可变注册资源。

Build `trigger` 在 ownership/state 检查与初步纯解析后、source 解析、registry credential 解析及 registered → waiting CAS 前运行。最终 `fromImage`/`fromTemplate`、steps、commands 和 resource assertion 均重新验证，凭据按最终 source 解析。waiting → building 的 execution claim 明确没有 Hook。

回调不在持有 Sandbox lifecycle lock、SQLite transaction 或 CAS callback 内运行。Sandbox pause/resume/delete 和 Build trigger 先捕获前置状态、解锁、执行 Hook，再在 mutation fence 下权威重读后提交。陈旧结果被拒绝，绝不应用到新的 run、snapshot、ownership 或 Build state。Context deadline 只是协作取消，Core 不在 detached goroutine 中丢弃一个进程内 Go 回调。

匹配 `extension.ErrRejected` 的错误产生固定策略拒绝：直连 API 为 403，集群为相应 rejected ACK。其他错误只在日志保留私有细节，对外固定为 temporary-unavailable 503。修改后候选的 core validation 仍保持普通 400/409 契约。

`SandboxCreateRequest.IdleTimeout *int64` 与 `SandboxView.IdleTimeout *int64` 保留
nil（关闭）和 0（立即）的区别，正数为整数秒。Create hook 可修改该策略，最终值由核心
重新校验并沿 standalone/cluster 的类型化创建链持久化。它不属于模板或 metadata。
`SandboxPauseRequest.IfIdleSince *time.Time` 与 `IfIdle`、`CaptureKind` 一样由核心拥有；
hook 修改、删除或通过指针原地改写时间均拒绝。携条件的 resource-paused 实例返回冲突，
不通过扩展接管绕过终检。完整合同见 [节点 Pause](sandbox-lifecycle_zh.md#capture-and-pause)。

<a id="conductor-api-wrapper"></a>

### Conductor API wrapper

同一对象还可实现：

```go
type APIWrapper interface {
    WrapAPI(http.Handler) http.Handler
}
```

`WrapAPI` 在 Start 后调用一次，返回 nil 会终止启动。Wrapper 可增加私有路由、在调用 next 前改写请求、覆盖 core 路由、反代其他服务或直接返回本地响应。框架不恢复 panic、不保留前缀、不检测路由冲突、不规定私有鉴权，也不要求必须调用 next。

公共 `api.<domain>` listener 与 conductor config socket 的 API fallback 使用同一个被包装的 handler。Config socket 的 task、run、admin、plugin、secret-management 路由不经过 wrapper。Conductor 没有数据面 handler。扩展为 nil 或没有 APIWrapper 时，直接使用现有 core handler 对象。

<a id="proxy-bootstrap"></a>

## Proxy bootstrap

运维入口仍只有 `node-ctl proxy serve --config ...`。公共 Load/Decode 只做环境无关的 strict
decode、defaults 与 provided-value validation；内置路径由 node-ctl 显式 final validate，custom
路径则延后到 master `Configure` 后。`paths.proxy_executable` 非空时，node-ctl 校验 protected
absolute executable 的 runtime owner/mode/identity，再把公共 `config.Proxy` 的
bootstrap snapshot 写入有大小上限且禁止 write/grow/shrink 的 sealed memfd；环境变量只传
FD 编号，配置正文与 TLS 材料不进入 argv 或环境。node-ctl 从已验证的同一打开文件原地 exec
xproxy，失败不回退内置实现。xproxy 直接运行、bootstrap 缺失/损坏或 component/file identity
不匹配均 fail closed；这是进程组织和防误用，不是抵抗同 UID 恶意进程的密码学认证。

可编译示例见 [examples/custom-proxy（英文）](../examples/custom-proxy/README.md)：

```go
app := proxy.New(proxy.Hooks{
    Configure: func(ctx context.Context, cfg *proxy.Config) error {
        // master-only declarative override
        return nil
    },
    BindRuntime: func(ctx context.Context, process proxy.Process, rt *proxy.Runtime) error {
        // bind process-local logger / TLS provider
        if process.Role == proxy.RoleMaster {
            rt.MasterExtension = newMasterExtension()
        } else if process.Role == proxy.RoleWorker {
            // Construct a fresh instance for this worker epoch.
            rt.WorkerExtension = newWorkerExtension()
        }
        return nil
    },
})
if err := app.Run(); err != nil {
    log.Fatal(err)
}
```

`New` 无副作用；`Run` one-shot、处理 SIGINT/SIGTERM且不调用 `os.Exit`，上层托管可用
`RunContext`。零值/nil App 在 signal、component bootstrap 或 worker bootstrap 处理前返回
必须由 `proxy.New` 构造的明确错误。master 固定执行 bootstrap decode → clone → `Configure` exactly once → 校验
`paths.proxy_executable` 未改变 → final validation → 再 deep-clone/canonical serialize/digest
冻结 EffectiveConfig → `BindRuntime(master)` → 启动 core。Configure Hook、provider 或 final
validation 失败时尚未创建 SHM、listener、routesync session 或 worker。若设置
`MasterExtension`，core 创建共享路由表与进程内 traffic aggregate 后调用其
`Start(ctx, MasterHost)` 恰好一次；Start 失败时尚未绑定 listener、启动 routesync 或 worker，
已建 SHM 会清理。Start 成功后同一对象的可选 `ManagementWrapper` 能包装
`stats_socket` handler；能力只检查一次并冻结，返回 nil handler 会中止启动。

worker 固定由 master 的 `/proc/self/exe` reexec：内置 master 得到 node-ctl worker，custom master
得到 xproxy worker，配置中的 executable 不参与选择。master 通过另一 sealed memfd 传递 frozen
EffectiveConfig、digest、worker id/epoch、FD protocol/mapping 与当前 executable identity；listener、
wake/notify、stats、MMDS RPC、独立 admission arena 等作为继承 FD 传入,并同时校验 worker
index/epoch、arena version/size/layout。worker 严格验证后调用
`BindRuntime(worker)`。每个 worker epoch 都得到新的 `Runtime`，不得复用上一 epoch 的
`WorkerExtension` 实例。worker 完成 stats hello/ready、构造 Host 并等待初始 route-table sync，
随后调用 `WorkerExtension.Start` 恰好一次、冻结同一对象的可选 `IngressWrapper`，成功后才
Serve.Start 错误或 nil wrapper 不开放 data listener,由既有 master supervisor 重启
worker。worker 从不读取 `proxy.yaml`，也不调用 `Configure`；因此配置文件被替换或删除不影响
replacement worker。

Worker 是专用、单次运行的子进程：内置与定制入口在 `Run` 返回后必须退出 worker 进程。成功建立的 route SHM 与 admission 映射存活到进程退出；`PreparedWorker.Close` 只关闭继承描述符，不卸载仍可能被 handler/extension/traffic GC 引用的映射。Supervisor 仍须确认进程退出后才清理共享计数。普通 HTTP 与 HTTP/2 CONNECT 的取消会关闭 backend，与有效流量限制无关；HTTP/1 hijacked CONNECT 保留半关闭语义。详见 [worker 生命周期与转发取消](node-proxy_zh.md#worker-lifetime)。

公共 `Config` 仅含可序列化声明。`Runtime` 是拒绝 JSON 编解码的进程对象，开放 logger、
启动期 TLS material provider，以及按 process role 使用的可信、静态编译
`MasterExtension`/`WorkerExtension`。provider 返回
certificate chain、`crypto.Signer` 与可选 client CA pool，不能替换任意 `*tls.Config`。
provider 非 nil 即为权威来源，错误不回退 cert/key 文件；最低 TLS version、HTTP/2 ALPN 与
client-auth 策略仍由 core 固定。V1 不支持配置、材料或 Extension 热更新，custom component
与 node-ctl 必须来自兼容版本。

`MasterHost.Routes()` 提供 applied route 的 `Get`、generation-based `Watch` 与
`SyncState(initializing|syncing|synced|stale)`。完整 generation 是
`sync_begin → snapshot upsert* → sync_end`，之后按发布顺序发送 live upsert/delete；断线发送
`sync_lost`。慢 watcher 只使自身 generation 失效并自动 full resync；允许重复、不保证观察到
每个中间变化，也不是 durable audit。View 复制身份、profile/template/state/RunID、当前 endpoint、
artifact location、fingerprint 与 route revision，不复制原始 secret/token，也不增加 route metadata
或 SHM schema。observer 只在 core SHM apply 成功后非阻塞发布，绝不影响 routesync、barrier ACK、
Wake 或 worker notification。

`MasterHost.Traffic().Get` 以当前 route identity 直接读取 master 的进程内 worker aggregate，
不经 stats UDS 回环，返回 map/pointer 副本；V1 没有 Traffic Watch。断线期间保留 route 仍可查询，
要求新鲜度的调用者同时检查 Route `SyncState`。核心保留 `/readyz` 与 `/status`；Management
wrapper 可添加、覆盖或透传其他本地 route。框架不再保留额外 namespace、不做 route conflict 检测，也不规定扩展认证。

`WorkerHost.Process()` 返回当前 worker id/epoch；`GetRoute(sid)` 只做当前 SHM 点查并返回
独立的非秘密 `RouteView` 副本，不暴露 raw record/Router/可变指针，也不提供 worker Route
Watch.`IngressWrapper` 在 canonical Host/Header 与 CONNECT parser 之前接收 raw request;
wrapped handler 只服务节点 `data_listen`,MMDS listener 不使用它.Extension
可自行定义 Header/path/auth、覆盖或本地响应；未匹配请求调用 `next` 即保留 core token 与
native exec 语义。

私有认证完成后，`WorkerHost.ForwardAuthorized` 可复用 core 的
`LookupRoute → TryBeginParking → ActivateRoute/Wake/binding revalidation → optional Revalidate →
dial → ordinary HTTP/CONNECT → traffic close`。该 helper 拥有 `ResponseWriter`，返回后调用方
不得再写错误；它不校验 Kuasar `X-Access-Token`。`Revalidate` 在 activation 后、dial 前执行；
普通 HTTP 的 `Rewrite` 只收到 guest-facing clone，失败时不写任何 guest request bytes；CONNECT
不调用 Rewrite。generic helper 拒绝 native exec，后者继续经 `next` 走 KAT + per-command CEL。
本接口复用 core 的 [HTTP/1.1 WebSocket 转发](node-proxy_zh.md#http11-websocket-forwarding)，不增加扩展专用传输接口。

该 API 只对应独立 Proxy,不为 conductor 增加数据面 factory;也不开放原始 Router,
SHM、listener、routesync、stats、dial target 或 credential records。除同一 master Extension 的
可选 management wrapper 和同一 worker Extension 的可选 ingress wrapper 外，不引入 Go plugin、
运行时发现、多 Extension registry、通用 lifecycle hook、secret resolver 或 DI container。
`node-ctl config proxy` 只做 declarative/bootstrap 与
executable metadata 诊断，绝不执行 xproxy、调用 Runtime provider，或用诊断命令 EUID 代替实际
启动的 runtime owner 校验。详细 Extension 契约在下文定义。

Proxy 的 [公共材料类型](../app/proxy/proxy.go) 与 Conductor 有明确区别:

| 类型 | 字段或方法 |
|---|---|
| `Config` | `config.Proxy` 的 alias |
| `Runtime` | `ListenerFiles map[string]*os.File`, `Logger *slog.Logger`, `TLS TLSMaterialProvider`, `MasterExtension extension.MasterExtension`, `WorkerExtension extension.WorkerExtension`;忽略另一角色的 extension 字段 |
| `TLSMaterial` | `CertificateChain [][]byte`, `PrivateKey crypto.Signer`, `ClientCAs *x509.CertPool`;没有 `RootCAs` |
| `TLSMaterialProvider` | `TLSMaterial(context.Context) (TLSMaterial, error)`;没有 purpose 参数 |
| `TLSMaterialProviderFunc` | 与该方法签名完全一致的函数适配器 |
| `Process` | `Role Role`, `WorkerID string`, `WorkerEpoch uint64`;master 的 worker 字段为零值 |

`RoleMaster = "master"`,`RoleWorker = "worker"`。证书/signer 匹配与成对提供、空材料关闭 TLS、
配置 `ClientCAs` 后要求通过验证的客户端证书,遵循相同 server-material 约束。
Core 固定最低 TLS 1.2 与 `h2`/`http/1.1` ALPN。
`Hooks.Configure` 签名为 `(context.Context, *Config) error`,
`Hooks.BindRuntime` 为 `(context.Context, Process, *Runtime) error`,如上例。
映射与传输清理统一见 [Proxy worker 生命周期](node-proxy_zh.md#worker-lifetime);
下述 source、Hook 与 wrapper 接口不构成另一套数据面实现。

<a id="proxy-lifecycle-named-listeners-and-inplacerestart"></a>

### Proxy 生命周期、命名监听与 InplaceRestart

在 [InplaceRestart 流程](node-proxy_zh.md#inplacerestart)中，A 是原 master，B 是临时服务实例，A′ 是原 PID exec 后的实例。

每个 master 实例从操作受理时的相同原始输入执行一次 Configure；B 的派生路径不会成为
下次基线。BindRuntime 在各 master 与 worker epoch 中重新创建进程材料。
InplaceRestart 在固定目标映像中重新初始化，不修改运行中实例的冻结配置，也不动态加载扩展。

Master 的 BindRuntime 可交付 `Runtime.ListenerFiles map[string]*os.File`。
成功返回即把文件关闭责任移交 App，包括后续启动失败；Hook 返回错误时仍由提供者负责。
返回后冻结命名集合；调用者要保留句柄须提供独立副本。Worker Hook 不得交付监听文件，
worker 使用内部 bootstrap 副本。`app/activation.Receive()` 可接收环境 FD；
node-ctl 链路中的最终 master 自动消费 activation。两种来源不得重复交付同名文件。
配置显式选择名称，见[监听与部署规约](node-proxy_zh.md#listener-ownership)。

公共 App 提供：

```go
type RestartID string
func (a *App) WaitReady(context.Context) error
func (a *App) Status() Status
func (a *App) Shutdown(context.Context) error
func (a *App) InplaceRestart(context.Context) (RestartID, error)
```

WaitReady 等待本实例业务就绪，包括初始 Bookmark 和全部配置 worker。
Status 返回独立快照，区分本地、整个服务和操作状态。Shutdown 包含 B，以第一次调用固定
期限；timeout 为 0 时显式调用仍优雅排空，不设置隐含期限。强制收尾返回可识别的
`ErrForcedClose`；取消等待不取消实际清理。Run 前已请求停止
就不再启动。在 handler 内应异步安排停机，避免等待自己的请求排空。

InplaceRestart 返回受理结果与 ID。受理前 context 取消会中止请求，受理后引擎独立推进。
最终结果通过 Status 与日志观察，原 Go 调用栈不跨 exec 保留。
`ErrNotReady`、`ErrStopped`、`ErrRestartInProgress`、`ErrIncompatible` 可用
`errors.Is` 识别。Conductor、目标或资源不兼容，以及扩展缺少结束能力，会在排空 A 前
拒绝操作。B 与 worker 不能发起嵌套操作。

`inplace_restart` 默认 false，仅控制原生主入口注册 SIGUSR2；两种取值下直接调用 App
都要求正值 `shutdown_timeout`。timeout 为 0 时启用信号会在配置校验时拒绝。
Run 保留 SIGINT/TERM；RunContext 由嵌入入口自行组装信号和触发器。自定义触发器应只安装
在 `Status.CoordinatorPID` 等于当前 master PID 的主协调实例，并在程序入口重新运行时
保持原配置。核心动作不选择信号。

Master 与 worker 扩展都可实现 `app/proxy/extension` 中的可选 [`extension.Shutdown` 结束接口](../app/proxy/extension/extension.go)：

```go
type Shutdown interface {
    Shutdown(context.Context) error
}
```

业务排空后，核心先取消 Start context，再用剩余预算调用 Shutdown。扩展等待后台工作
结束，只释放自有材料，也应处理部分失败的 Start。无后台工作的扩展可立即返回。
普通启动兼容没有此接口的扩展，InplaceRestart 则始终要求该接口，与信号开关无关。
回调错误保留原有含义，不仅因返回错误就标记强制关闭；超时和实际强制清理分别可观察。
`Traffic().Get` 的 `InplaceRestart` 标记服务观测可能不完整，idle 消费方应等待正常单实例读数。[custom-proxy 示例](../examples/custom-proxy/README_zh.md)
等待路由 Watch 退出。生命周期、listener 与控制资源仍由核心拥有；扩展不得关闭服务共享
listener，也不得在 Shutdown 完成后继续使用 Host。

<a id="proxy-master-extension"></a>

### Proxy master 扩展

独立 Proxy 可在 master 的 `BindRuntime` 调用中设置 `proxy.Runtime.MasterExtension`，使用不依赖 `internal/*` 的公共叶子契约：

```go
type MasterExtension interface {
    Start(context.Context, MasterHost) error
}

type MasterHost interface {
    Routes() RouteSource
    Traffic() TrafficSource
}
```

Master 进程持有一个对象。Master 创建共享路由表、独立跨 worker admission arena 和进程内 traffic aggregate，调用 Start 精确一次，然后才绑定 listener、启动 routesync 与 worker。Start 错误终止启动并移除已创建的 SHM/socket。Master 退出时取消传入 context；与 Conductor 相同，Start 应启动而不是等待长期扩展 goroutine。

Start 成功后，同一对象仅检查一次可选 management 能力：

```go
type ManagementWrapper interface {
    WrapManagement(http.Handler) http.Handler
}
```

`WrapManagement` 包装 stats_socket 上的既有 handler。核心保留 `/readyz` 与 `/status`；
其余路径继续支持增加/覆盖本地 handler、反代或调用内置 traffic handler。
没有额外保留 namespace 或冲突 registry。返回 nil 会终止启动，不恢复 panic。
扩展为 nil 或不提供该接口时，直接使用原 handler。

<a id="master-route-source"></a>

#### Master 路由源

```go
type RouteSource interface {
    Get(context.Context, string) (RouteView, bool, error)
    Watch(context.Context, func(RouteEvent) error) error
    SyncState() RouteSyncState
}
```

对象缺席时单点读取返回 `false, nil`;nil Watch callback 被拒绝。
`RouteEvent` 含 `Generation uint64`、`Kind RouteEventKind`、`SandboxID string` 与
`View *RouteView`,Upsert/Delete 均有 View。[RouteView 与枚举](../app/proxy/extension/route.go)
定义本地/稳定身份、profile/template/lifecycle/RunID、Envd/CI socket、FloatingIP、artifact
location、完整凭据指纹与 `Revision uint64`。

`RouteSource.Get` 返回 master 成功应用到 core table 的 route 的独立非秘密投影。包括 Sandbox 与授权身份、profile、template、state、RunID、当前本地 endpoint、E/S artifact location、凭据指纹和 core route revision；省略原始 secret、access token、MMDS 值和内部 SHM record。这用于减少日常事件数据与误日志，不是受信同进程代码的权限边界，也不为扩展增加 metadata 字段或新 SHM schema。Proxy 投影特意只暴露 `ArtifactLocation`，不含 ResumeSource kind 或 launch-mode gate，不能据此判定 paused 路由是否可以 Wake。

`SyncState` 返回 initializing、syncing、synced 或 stale。Routesync 断开将 source 改为 stale 并产生 sync_lost；服务中的 SHM 保留既有重连行为。后续 sync 在 bookmark 时替换投影，使 source 回到 synced。

`RouteSource.Watch` 遵循上面的 generation 规则。完整的一代为 sync_begin、排序后的 applied-route 快照、sync_end，之后是有序 live upsert/delete。Source reset 或有界队列滞后只放弃该 watcher 未完成的一代，source synced 后开始新的全量快照。允许重复，不保证观察所有中间态，也不是持久审计流。

Observing sink 仅在 core SHM 操作成功后更新扩展投影。发布有界且非阻塞，回调仅在调用 Watch 的 goroutine 运行。扩展滞后、回调错误或 resync 不能终止 routesync、阻塞 SHM 修改和 worker notification、推迟 RouteBarrier ACK，或影响 Wake/activation。

<a id="master-traffic-source"></a>

#### Master traffic 源

`TrafficSource.Get(context.Context, string) (TrafficView, error)` 没有 found boolean 或 Watch。
`ErrTrafficUnavailable` 表示 route identity 或完整 worker contribution 不可用;
`ErrTrafficConflict` 表示当前 route state 不能生成请求的观测。
[TrafficView](../app/proxy/extension/traffic.go) 含 `SandboxID`、`Profile`、`State`、
有效 `MaxInflight config.MaxInflight`、`Inflight TrafficInflight`、`IdleSince *time.Time` 和
`Services map[string]ServiceTrafficView`。Inflight 含 `Parking`/`Connected uint64`,每 service
另含 `IdleSince *time.Time`。`config.MaxInflight` 含 `Total`、`Forward`、`E2BEnvd`、
`E2BCodeInterpreter`、`Exec uint32`(JSON 为 `total`、`forward`、`e2b:envd`、
`e2b:code-interpreter`、`exec`);零表示无限,`Unlimited() bool` 检查整个向量。

traffic extension 投影不暴露 RunID;Proxy 在内部保留 route/run/worker fence. `Connected` 替代原来的逻辑 `Egress` 字段,仍仅在 backend 最终 Close 时结束. conductor `Host.Stats().ReadStats` 还发布平铺 `Platform`/`Transit` 计数和空 `Egress`,与公开 API 共用同一份原生读取.

`TrafficSource.Get` 在进程内直接组合当前 applied route 身份、有效的 per-Sandbox maxInflight policy 和 MasterStats；它不查询 stats UDS，也不从 conductor Sandbox 行推导限额。`TrafficView.MaxInflight` 使用 canonical `config.MaxInflight` 结构；返回的 map 与时间指针是独立副本。V1 明确没有 traffic Watch。重连期间保留的 route 仍可查询，需要新鲜状态的调用方还必须检查 `Routes().SyncState()`。

<a id="proxy-worker-extension"></a>

### Proxy worker 扩展

每次 worker re-exec 都以新的 Runtime 调用 BindRuntime，定制 Proxy 可在此为该 epoch 构造一个新的扩展对象：

```go
type WorkerExtension interface {
    Start(context.Context, WorkerHost) error
}

type WorkerHost interface {
    Process() Process
    GetRoute(string) (RouteView, bool)
    ForwardAuthorized(http.ResponseWriter, *http.Request, ForwardRequest)
}
```

Worker 重建 SHM table、listener、update/wake channel 和进程内客户端，构造 Host，等待所需初始 routesync，然后精确调用一次 Start。Start 错误使 data ingress listener 不进入服务，由既有 master supervisor 重启该 worker epoch。Epoch 结束时取消传入 context。

Start 成功后，同一对象仅检查一次可选 raw ingress 能力：

```go
type IngressWrapper interface {
    WrapIngress(http.Handler) http.Handler
}
```

最终 handler 在该 epoch 内冻结，原样用于节点的 data_listen。它先于 ParseSandbox、ParseConnect 和 core token 准入收到请求，因此可定义私有 Header/path/authentication 契约、改写 canonical E2b-Sandbox-* 输入再调用 next、直接响应、访问其他上游或有意覆盖标准请求。需要内置行为时，未匹配请求应调用 next。MMDS 不使用该 wrapper。返回 nil 终止 worker epoch，不恢复 panic；worker extension 为 nil 或不含 IngressWrapper 时直接使用原 core handler。

<a id="worker-route-point-lookup"></a>

#### Worker 路由单点查询

`GetRoute` 从 worker 当前 SHM point lookup 复制独立公共 RouteView，暴露与 master 投影相同的既有非秘密字段和 revision，而非原始 SHM record、router、token 或可变指针。Worker V1 不提供 route Watch；动态观察仅在 master。这个小接口面是 API 约束，不是受信同进程代码的安全边界。

<a id="authorized-core-forwarding"></a>

#### 已授权 core 转发

`ConnectTarget {Service ConnectService; Port int}` 选择后端。Service 常量为
`ConnectServiceLegacy = ""`、`ConnectServiceForward = "forward"`、
`ConnectServiceE2BEnvd = "e2b:envd"`、`ConnectServiceE2BInterpreter = "e2b:code-interpreter"`、
`ConnectServiceExec = "exec"`。Legacy/forward 要求 port 为 `1..65535`;
`ForwardAuthorized` 拒绝 Exec,后者必须走内置 KAT/逐命令 CEL 路径。
见 [公共 target 类型](../app/proxy/extension/worker.go)。

`ForwardAuthorized` 供已完成私有鉴权、但需要复用 core 路由和传输流程的 wrapper 使用：

```go
type ForwardRequest struct {
    SandboxID string
    Target    ConnectTarget
    Revalidate func(context.Context) error
    Rewrite    func(*http.Request) error
}
```

它拥有 http.ResponseWriter，并完成所有成功或失败路径的响应；调用方必须返回，不能在它之后再写一个错误。它明确不验证 Kuasar 的 X-Access-Token；需要该 token 契约的 wrapper 应先 canonicalize 请求，再调用 next。

固定顺序为：无副作用 route lookup 和 target validation、共享 per-Sandbox admission 与 traffic parking、ActivateRoute/Wake 和 admission/route binding 重验、可选 Revalidate、backend dial、普通 HTTP/CONNECT 传输、traffic close/idle 记账。Revalidate 在 activation 之后、dial 之前运行，使私有 registration、policy generation 或 lease revision 能对恢复后的路由施加 fence。其错误细节只写日志，客户端收到固定 stale-policy 响应，不连接旧 backend。

一个逻辑请求无论直接 ForwardAuthorized，还是 canonicalize 后调用 next，admission 都只发生一次；wrapper 不能嵌套这两条路径。拒绝先于 Wake、activation 或 dial，使用 core 的 429 max_inflight_reached。Admission lease 和 parking/connected 记账共享普通响应、CONNECT relay、取消及失败 cleanup 的单一生命周期。Generic helper 仍拒绝 native exec，因此不能绕过 KAT/CEL/首帧 gate，也不能把 exec admission 提前到 gate 之前。

普通 HTTP 的 Rewrite 收到独立的 Guest 请求副本。回调后 core 完成最终 hop-header/transport 归一化，回调失败则不写任何 Guest 请求字节。CONNECT 没有 Guest HTTP 请求，绝不调用 Rewrite。Generic helper 拒绝 native exec target，标准 exec 继续走 next 与 KAT、逐命令 CEL 路径。Helper 共享 core 的 HTTP/CONNECT 传输，包括 [HTTP/1.1 WebSocket 转发](node-proxy_zh.md#http11-websocket-forwarding)；升级后等待 relay 结束才返回，wrapper 不维护另一套 WebSocket 传输或流量生命周期。

<a id="ingress-boundary"></a>

### Ingress 边界

Worker IngressWrapper 只在 Proxy data_listen 可达。Conductor 公共 listener 与 config-socket API fallback 均使用被包装的控制 API handler，绝不将普通 HTTP/CONNECT 转发给 worker。Cluster router、registry、placer 不增加 extension 或 private ingress；私有部署必须先在外层 canonicalize 集群请求，再进入既有 canonical 集群路径。

<a id="telemetry-bootstrap-and-extension"></a>

## Telemetry bootstrap 与扩展

唯一操作入口为 `node-ctl telemetry serve --config telemetry.yaml`。
`config.LoadTelemetry`/`DecodeTelemetry` 返回 `*config.Telemetry`，沿用有界 strict YAML
decode 和一次默认化。省略的 external endpoint 可由 Configure 提供；显式非法值在
decode 阶段就失败。`ValidateTelemetryFinal` 校验完整声明，不重新套用默认值。`Clone`
深拷贝 map、slice 和原生 Collector 声明。`node-ctl config telemetry` 只诊断声明和 executable
metadata，不运行 extension 或 material provider。

`paths.telemetry_executable` 为空使用内置组件；否则 node-ctl 校验并打开受保护静态
executable，把 file identity 放入已有 sealed memfd bootstrap，并原地 exec 同一已校验
文件。Component/role 为 `telemetry`，不是 Proxy master/worker。直接执行、无效/缺失
bootstrap、executable identity 不匹配和不安全 runtime owner 均 fail closed。Config bytes
不进入 argv/environment。Custom App 将当前 executable 与 bootstrap 对比，保留不可变
dispatch path；Hook 不能把它重定向到另一个 executable。

```go
app := telemetry.New(telemetry.Hooks{
    Configure: func(ctx context.Context, cfg *telemetry.Config, rt *telemetry.Runtime) error {
        rt.Extension = myExtension
        // 可选绑定 rt.QueryBackend、rt.QueryHeaders、rt.MetricsHandler、rt.Collector。
        return nil
    },
})
err := app.Run() // RunContext(ctx) 使用显式父生命周期。
```

New 无副作用，App 只能运行一次。Configure 是唯一 startup hook，早于 store/listener/
receiver 副作用。Configure 返回后，App 先检查不可变 executable 并校验最终声明，再 clone
config。Runtime resolution 检查 binding 与配置是否匹配，调用已提供的 authoritative
`QueryHeaders` provider，并重新校验得到的 headers。Provider 不能修复非法的 Configure 声明。
随后 core 仅在启用时打开 local TSDB，构造选定 query backend（包括定制 `QueryBackend` factory），
再启动 extension、可选 Collector graph、选定 HTTP query handler 和 Plugin subscriber。
`Runtime` 拒绝 JSON 序列化/反序列化，包含进程内 Logger、Extension、QueryBackend、QueryHeaders、MetricsHandler 及可选 advanced Collector binding。私有协议也不要序列化 Runtime，
Hook 返回后不要保留并修改 Configure 的声明。

`app/telemetry/extension` 是普通 provider-neutral 叶包：

| Binding | 契约 |
|---|---|
| `Extension.Start(ctx, Host)` / `Shutdown(ctx)` | 每进程一个对象。Start 早于 ingress；Start 失败也执行 Shutdown。保留工作属于传入 context，必须随取消停止 |
| `Host.Reader()` | 选定查询 backend 的 Reader; write-only 为 nil;不提供 lifecycle、raw RouteEntry、secret 或 receiver handle |
| `Reader.Bounds(ctx, Selection)` | 对精确 SandboxID、metric 名和存在且相等的属性 (空字符串不匹配缺失) 返回首末保留观测及 found/error; 不 fallback StableID |
| `Reader.Query(ctx, Query)` | Selection 加 Start/End、Raw (规范化后的默认值) 或逐 series 独立 Max 与 Step; 返回含 metric、完整属性和时间/数值点的 `[]Series` |
| `QueryBackend` | Reader 加 Shutdown, 不要求 Write |
| `MetricsHandler(QueryScope)` | 创建标准 HTTP handler, 接收已授权 SandboxID 与永久限定 scope 的 Reader; 定制输出属于独立 HTTP 合同 |
| `HealthReporter.Errors()` | 可选不可恢复后台错误 channel；收到报告或 channel 关闭时撤销查询可用性并停止组件 |

`Runtime.QueryBackend` 接受 context 和复制的 `TelemetryQuery` 声明, 仅与
`query.backend: custom` 配对. 错误或 nil 结果不回退 local. 构造同时返回已拥有的
backend 与 error 时, core 仍关闭该 backend. `Runtime.QueryHeaders(ctx)` 替换内建
Prometheus/ClickHouse backend 的完整读凭据 map. 空 map 也 authoritative; provider
失败不使用旧 YAML 凭据. 返回 map 会被复制. `Runtime.MetricsHandler` 必须与
`query.handler: custom` 配对. Handler 获得 `QueryScope.Reader`, 即使改用另一
context 或身份属性 selector 也不能替换已授权精确 SandboxID. 通用 Reader 不包含七字段
enum 或固定来源表. 默认 E2B adapter 拥有其七项可配置映射和默认 envd source.
Query-only 省略 Collector; 只有 `local.enabled` 才打开 TSDB, 只有 Collector 的
`sandboxlocal` exporter 写入它. 定制 backend 不需要 exporter 或 dummy Write 方法.
原生 exporter 凭据使用 confmap
provider, 如组件配置内的 `${env:NAME}` 或 `${file:/path}`. 旧 ExporterHeaders binding
和逐组件 Configure wrapper 已移除; 静态 config provider 可按相同 Collector resolver
契约提供私有材料.

普通 extension 契约不导入 OTel 类型. Advanced integration 使用
`app/telemetry/otel.Components` 的 `Receivers`、`Processors`、`Exporters`、`Connectors`、
`Extensions`、`Providers`、`Converters` factory 列表. 每个 type 只注册一次, 原生配置
创建 `type/name` 实例并连接 pipeline. 原生 confmap unmarshal/validation 拒绝不支持的
选项、未知组件及不一致 pipeline 引用. `service.telemetry`、`service.extensions` 保留
原生语义. 已链接的通用 signal 均可用, 不用 metrics-only wrapper 阻断普通 logs/traces.
静态 factory 使用本次选定 Collector 版本, 不承诺 binary plugin ABI.

Core 在来源接纳时将沙箱身份写入 pdata resource attributes. 标准 batch 可包含多个
沙箱的 resource, 各自身份独立保留. Pause/delete 后的 queue/retry 保留已接纳样本,
不依赖私有请求 context 或 exporter 阶段的 route lookup. Envd 拒绝迟到未接纳 fetch;
OTLP 仍使用已固定的实际 FloatingIP peer; conductor stats 信任已授权对象读取, 包括
paused saved usage. 普通基础设施 receiver 不要求 SandboxID. `application.run_id` 等
应用属性保留. 可信部署配置与静态扩展属于原信任域; 显式转换 resource attributes 时
须维护期望的数据归属. 它们不会得到额外 discovery、生命周期或网络绑定权威.

关闭时先撤销 Plugin lease、drain query/ingress，再依次关闭 Collector、Extension、
query backend 与可选 local TSDB; 每步 cleanup 都有有界 context。Extension 在 Shutdown 后不能继续使用
Reader。Core identity、Collector-only collection write、SandboxID lookup 和 no-Wake 规则
不可配置。完整默认值、storage/network/query 契约由 [Telemetry](observability_zh.md#telemetry) 维护；
可构建 [custom telemetry 示例](../examples/custom-telemetry/README_zh.md) 将普通 lifecycle/
material 代码与 advanced Collector 代码分开。

<a id="boundaries"></a>

## 边界

Conductor、Telemetry、Proxy master 或 worker 扩展为 nil 时保留内置启动与请求行为，不创建 event hub、watcher goroutine、lifecycle callback 或 wrapper。Cluster router、registry、placer 没有扩展对象；节点本地 Hook 和观察不改变 node-link ACK、exact replay、幂等或 stable SandboxID → NodeSandboxID 的权威关系。

此 API 没有 namespace、固定 extension URI、动态加载、热更新或 component compatibility version。WebSocket 属于共享 core transport，不增加扩展专用 API。

可构建程序见 [`examples/custom-conductor`](../examples/custom-conductor)、[`examples/custom-proxy`](../examples/custom-proxy) 与 [`examples/custom-telemetry`](../examples/custom-telemetry)。
