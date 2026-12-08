[English](cluster-storage.md) | [简体中文](cluster-storage_zh.md)

# 集群元数据存储

Registry 在 SQLite、PostgreSQL 和 FoundationDB 上使用同一套元数据实现，保存执行所有权和已完成发布的 Node Group support。Node 持有私有 Group 上下文；Registry 根据已发布目录鉴权和选点。Router 与可选 Placer 通过 Registry 协议工作，不直接打开数据库。首次部署从[最小双节点集群](cluster_zh.md#minimum-cluster)开始。

[选择存储后端](#storage-backend-choice) · [升级或恢复 Registry](#storage-restore-boundary) · [查询事务和版本语义](#storage-engine-contract) · [查看大小与观察上限](#storage-bounds)

<a id="storage-backend-choice"></a>

## 选择并配置后端

首次启动前选择后端：

| 后端 | 部署方式 | 必需的持久输入 |
|---|---|---|
| SQLite | 一个 Registry 服务多个计算 Node | 私有、持久的本地数据库文件；不能由多个 Registry 进程共享，也不要放到网络文件系统 |
| PostgreSQL | 一个或多个 Registry peer | 同一个数据库、SQL schema/表与 Registry namespace，以及保存 DSN 的服务环境变量 |
| FoundationDB（默认） | 一个或多个 Registry peer | 可达的数据库、可读的 cluster file 和相同 namespace |

用 `run-cluster-ctl config registry --template` 生成完整角色配置，再选择后端。下面是**单 Registry** 配置的存储部分：

```yaml
storage:
  backend: sqlite                 # fdb（默认）、sqlite、postgres
  namespace: example/records-v2/   # Registry peer 必须相同
  sqlite_path: /var/lib/cluster-ctl/metadata.sqlite
  # postgres_dsn_env: CLUSTER_STORAGE_POSTGRES_DSN  # 仅 backend: postgres 使用
foundationdb:
  cluster_file: /etc/foundationdb/fdb.cluster
  prefix: example/                # 未填写 namespace 时用作旧配置的命名空间基底
```

只打开选中的后端。PostgreSQL 凭据来自配置中命名的环境变量，不进入 YAML 或 membership API。选择 `backend: postgres` 后，将实际 DSN 提供给 Registry 服务。使用交付的 systemd unit 时，创建 root 所有、权限 0600 的 `/etc/cluster-ctl/storage.env`，内容为 `CLUSTER_STORAGE_POSTGRES_DSN=postgresql://...`，填写实际数据库、用户、密码及 TLS 要求，再添加 drop-in：

```ini
# /etc/systemd/system/cluster-registry.service.d/storage.conf
[Service]
EnvironmentFile=/etc/cluster-ctl/storage.env
```

执行 `systemctl daemon-reload`，再按正常维护流程启动或重启该 Registry。操作员 shell 中的 `export` 不会配置已由 systemd 管理的服务。诊断输出不得打印 DSN，也不要通过命令行参数传递它。各 peer 的实际连接见[后端身份检查](#verify-storage-identity)。后端、namespace 和连接设置的变更需要重启。membership 中的 `https://` 通告必须配套 listener 的证书、私钥和 peer 信任；URL 本身不会启用 TLS。

SQLite 要求持久本地文件，每个已配置 membership version 都只能有一个 Registry member；使用 WAL、`synchronous=FULL` 和 immediate write transaction。PostgreSQL 使用 serializable transaction 与 `synchronous_commit=on`，启动时拒绝 `fsync=off`。数据库复制、故障切换、备份及一致历史恢复由部署方负责。FoundationDB 验证版本为 7.3.77，API 730。

**源码开发选项：** 仅面向 SQLite/PostgreSQL 的纯 Go 构建不需要 FDB headers、动态库、build tag 或 CGO。发布包用户继续使用完整原生包和 `run-cluster-ctl`，无需自行构建：

```sh
CGO_ENABLED=0 go build -o cluster-ctl ./cmd/cluster-ctl
./cluster-ctl registry --config registry.yaml
```

原生发布包仍包含支持 FDB 的二进制和固定运行库，支持的构建/启动入口仍是 `make build-cluster-native` / `run-cluster-ctl`。在纯 Go 构建中选择 FDB 会明确报错。

<a id="verify-storage-identity"></a>

### 以 Registry 服务身份核对后端

开放准入前，逐一核对各 Registry 服务实际加载的配置，包括最终生效的 `storage.namespace`。

- **SQLite。** 确认唯一的 Registry 服务能打开预期的持久本地 `storage.sqlite_path`，并能在其父目录写入 WAL 文件。在该服务看到的文件系统中核对挂载路径。
- **PostgreSQL。** 各 peer 须使用同一 PostgreSQL 部署、数据库、**SQL schema 和表**，以及同一 Registry namespace。启动与事务读写均使用未限定 schema 的表名 `kuasar_storage_v2`，服务角色的 `search_path` 决定实际解析到哪张表。为首次建表和后续读写配置相应权限。初始化完成后，使用每个 peer 实际的服务角色、连接选项和数据库，执行下面的只读查询。各连接返回的数据库、schema 和表应相同。空结果表示该连接无法解析表名。
- **FoundationDB。** 以服务身份核实配置的 cluster file 可读并指向预期的 FDB 部署。使用匹配版本的 FDB 客户端执行 `fdbcli -C /path/to/fdb.cluster --exec "status minimal"`，另行核对配置中的 namespace。

```sql
SELECT current_database() AS database_name, n.nspname AS schema_name, c.relname AS table_name
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.oid = pg_catalog.to_regclass('kuasar_storage_v2');
```

<a id="storage-restore-boundary"></a>
<a id="schema-and-upgrade-boundary"></a>
<a id="schema-与升级边界"></a>

## 升级或恢复 Registry

当前为 record schema v2。SQL 使用私有 `kuasar_storage_v2` KV 表和 namespace hash；FDB 在配置的 namespace 下使用私有记录 key。未指定 `storage.namespace` 时默认为 `foundationdb.prefix + "records-v2/"`，默认完整值为 `kuasar-sandbox/cluster/records-v2/`。

### 从实验版 FDB schema 重建

旧实验 schema 无法原地转换。适用于可以重新创建的执行状态：

1. 在旧版本关闭新准入，完成或显式删除本次部署管理的工作，停止旧角色。保留原数据库，并与新部署隔离。
2. 为新版本准备全新的 Registry 数据库或 namespace，以及新的 Node 状态。重新安装租户根凭据并应用 Group。
3. 从兼容的 canonical artifacts 及其依赖重新创建 Sandbox。新 Sandbox 会获得新的执行身份。

### 从同一 schema 的备份恢复

1. 关闭准入，停止可能写入旧状态或持有旧缓存的 Registry、Router 和 Placer。保留相应 Node 数据库、加密密钥和节点上的执行归属信息。
2. 使用后端原生方法恢复同一 namespace 的一致备份。SQLite 需要包含尚在 WAL 中的已提交数据。还原 namespace 时同时还原[列表游标密钥](cluster_zh.md#cluster-list-pagination)。租户根凭据、canonical artifacts 及其完整依赖需要分别备份。
3. 将恢复的 Registry 归属与 Node 上的实际执行状态对账，重启使用旧状态的进程，确认归属后再开放准入。Registry 备份无法将 Node 上的运行状态一并回滚。

若 Registry 执行归属已经丢失，现有控制面无法从 Node 数据库、route 事件、Group 定义或可移植快照恢复原身份。具体边界见[执行归属与故障恢复](cluster_zh.md#registry-state-ownership-and-disaster-recovery-boundaries)。

<a id="storage-engine-contract"></a>

## 共享实现与引擎契约

`internal/cluster/metadata` 定义业务记录与 repository 契约，`internal/cluster/metastore` 只实现一套业务逻辑。`internal/storage/record` 提供记录身份、revision、完整性、分块和条件写入。`internal/storage` 定义有序 byte key、`View`、`Update`、`Get`、`GetMany`、有界 `Scan`、`Put` 和 `Delete`；observation 是独立能力。`internal/storage/sqlengine` 和 `internal/fdbdriver` 只适配后端。架构测试禁止存储层导入业务包。Registry 接收 repository，不接收通用事务闭包。

引擎回调执行一次。读操作使用一致快照；写操作可串行化，覆盖不存在的 key、范围谓词，并能读到自身写入。`GetMany` 保持顺序、重复项以及“不存在”和“空 value”的区别。范围按 byte 字典序排列，cursor 为排他边界。跨事务分页不保留同一个快照。

只有确认已中止的事务返回 `ErrRetry`。记录层可在四秒操作期限内重试，同时保留 `Get` 和 `Expect` 建立的原始身份与 revision 条件。`CheckCurrent` 在每次物理事务中重新评估当前资格谓词，不跨重试固定该次读取的 revision。例如，heartbeat 或计数更新后，已选 Node 仍符合资格就不会使选择失效；Node 失去资格则返回 `Conflict`。该读取仍参与原生事务冲突检测，先前的 `Get` 或 `Expect` 条件也继续有效。这不授权更换身份或重新选点。重试中的范围扫描是一次新读取，需要固定候选或快照的调用方必须保留明确身份/版本或使用业务快照协议。提交结果不明时不自动重放；结果与 Node RPC 副作用只能在确认提交之后发布。

版本保持十字节 / 20 位十六进制形式，对同一 namespace 中同一个逻辑 key（包括删除和重建）单调有序；它不是原生 versionstamp、墙钟或全局提交顺序。原子记录变更使用 `max(被改记录的旧 revision)+1`。可见记录缺失仍以零表达期望不存在；隐藏 revision cell 保留原逻辑身份，删除后仍存在以避免 ABA。其规模随曾经变更的不同身份数量增长，不能用普通 TTL 回收。替换或恢复 namespace 需要丢弃旧进程缓存并明确新的历史边界。

长 equality-key 组件由公共 codec 哈希，原身份保留在 header/revision cell 并校验；scope prefix 保持不变。这不承诺哈希组件的用户字符串排序。需要排序的字段使用短定长编码；哈希规则由所有后端共享。

<a id="storage-bounds"></a>

## 边界与观察

| 限制 | 契约 |
|---|---|
| 物理 key | 2,048 字节，不含 namespace |
| 物理 value | 100,000 字节 |
| 记录分块 | 64 KiB，校验长度、数量、身份及 SHA-256 |
| 逻辑事务预算 | 已计量字节小于 9,000,000；staging 也有界 |
| 原生事务预算 | 同时满足后端限制；FDB 的 namespace/conflict-range 开销也计入 10 MB |
| Scan 请求 | 1–1,024 行，1 字节–2 MiB 字节预算 |
| 首个大记录 | 可单独超出请求页字节预算以保证进展 |
| 批量点读 | 最多 1,024 个 key |
| 一次 observation | 1–256 个持久条件 |
| observation owner 预算 | 8,192 槽，其中 256 为 catalog 保留 |

route 读取返回持久 revision 条件。注册观察时再次比较条件，因此读取与注册之间发生的变化会立即使结果失效。FDB watch 持久 revision cell。SQL owner 合并重复 key，以 256 个为批次轮询，100 ms 兜底，本地写入立即唤醒。PostgreSQL LISTEN/NOTIFY 加速相同的重读，不携带业务数据；先建立 LISTEN 再复查，断线会使活动观察失效。通知丢失或合并不能替代持久 revision 检查。Cancel/Close 等待资源回收；reservation 在连续重新注册时保留。

## 验证存储改动

在匹配的源码工作区使用[源码构建与测试流程](../CONTRIBUTING_zh.md#build-and-test)。`make test-source` 包含三个后端的存储和业务测试，覆盖条件更新、删除后重建、提交结果未知、路由观察、Group 发布和凭据引用回收。测试入口及所需环境见[源码测试定义](../test/source/source_gate.py)。验证特定拓扑与真实 Node 的交互时，使用[集群产品用例](../CONTRIBUTING_zh.md#node-validation)。
