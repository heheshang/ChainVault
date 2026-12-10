# ChainVault

> 链上资产监控与告警后端 —— 多链接入 → 索引 → 钱包签名 → 风控 → 告警分发 → 生产可观测。

当前进度：**P0–P3 全部完成，P4/P5 大部分完成，P6 全部完成，P7–P9 尚未开始**；
任务清单与验收标准见 [`docs/ChainVault-0到1任务蓝图.md`](docs/ChainVault-0到1任务蓝图.md)，逐项状态见下方[进度追踪](#进度追踪)。

---

## 环境要求

| 依赖          | 版本   | 说明                                        |
| ------------- | ------ | ------------------------------------------- |
| Go            | 1.27.x | `go.mod` 已锁定 `go 1.27.1`                 |
| Docker        | 29.x   | 只用于起本地依赖（postgres / redis / geth） |
| golangci-lint | 2.x    | 可选，`make lint` 未安装时自动跳过          |

---

## 快速开始

```bash
# 1. 生成 .env（从 .env.example 复制 + 填入本机随机数据库密码）
make env

# 2. 起本地依赖：postgres:17 / redis:7 / geth --dev
make up

# 3. 把 geth dev 账户地址（转成 EIP-55 校验和格式）写入 .env
make accounts

# 4. 跑测试与静态检查
make test
make lint

# 5. 跑主程序：连 geth 查余额
make run

# 停止
make down
```

> `.env` 含数据库密码与私钥，**已在 `.gitignore` 中**，绝不入库。
> 只有 `.env.example`（纯占位值）进版本库。

---

## 目录结构

```text
ChainVault/
├── cmd/
│   ├── monitor/           # 主服务入口（当前仍是 T0.2 的余额查询 demo）
│   └── indexer/           # 索引器长驻进程：RPC → eth.Reader → Scanner → PostgreSQL
├── internal/
│   ├── config/            # 环境变量加载与启动前校验
│   ├── logx/              # slog 封装（JSON + traceID 贯穿全链路）
│   ├── apperr/            # 领域错误分型与可重试语义
│   ├── evm/               # 地址派生 / 签名 / ERC-20 解码（含真实收据 testdata）
│   ├── blockchain/        # 教学用最简 PoW 链（不进主链路，可整体删除）
│   ├── chain/             # 用例层：领域类型 + 窄接口 Client（不 import go-ethereum）
│   │   ├── eth/           # 以太坊实现：reader / batch / subscribe / txbuild / send
│   │   └── ethereum/      # T8.1 占位，暂为空
│   ├── rpc/               # 两级限流的 JSON-RPC 客户端 + batch
│   ├── registry/          # 并发安全的地址订阅注册表
│   ├── audit/             # 用例：地址在指定区块区间是否收过款
│   ├── monitor/           # 阈值过滤 / 多目标监听 / 断流补扫
│   ├── indexer/           # 区块扫描器与游标推进
│   ├── store/             # PostgreSQL 仓储（数据与游标同事务）
│   ├── wallet/            # nonce 分配器 + 单地址串行派发器
│   ├── risk/              # T7.3 占位，暂为空
│   └── alert/             # T8.2–T8.4 占位，暂为空
├── migrations/            # 0001_init 的 up/down SQL
├── deploy/                # docker-compose 本地依赖编排
├── tools/addr/            # 地址 EIP-55 校验和转换小工具
├── docs/                  # 任务蓝图与设计文档
└── Makefile
```

---

## 已实现能力

### 密码学与链数据模型（`internal/evm`、`internal/blockchain`）

| 能力                 | 说明                                                               |
| -------------------- | ------------------------------------------------------------------ |
| 地址派生             | 私钥 → 公钥 → `Keccak256(pubkey[1:])` 末 20 字节 → 地址            |
| EIP-55 校验和        | 自己实现大小写混排算法，**不**依赖 `common.Address.Hex()`          |
| 签名与公钥恢复       | 消息哈希 → `crypto.Sign` → `SigToPub` → 比地址，含"改一个字节"反例 |
| ERC-20 Transfer 解码 | 按 `Topics[0]` 过滤、严格校验 topics/data 长度、精度换算           |
| 最简 PoW 链          | `blockchain/pow.go`：教学代码，含难度耗时与篡改校验测试            |

**关键实现约束**（这些是静默失败的常见来源）：

- 用 **Keccak-256**（`sha3.NewLegacyKeccak256`），不是 SHA3-256 —— 两者填充字节不同，混用地址全错
- `crypto.Sign` 只接受 32 字节哈希；返回的 `V` 是 **0/1**，不是 27/28
- `Topics[1][12:]` 取末 20 字节（高 12 字节补零）
- 金额是**最小单位整数**，展示前必须除以 `10^decimals`

### 工程能力

| 包                          | 能力                                                                                                  |
| --------------------------- | ----------------------------------------------------------------------------------------------------- |
| `internal/config`           | 全部配置从环境变量读，`Load()` 启动即校验，缺项时明确指出**缺哪一项**                                 |
| `internal/logx`             | 基于 `log/slog` 的 JSON handler，`context` 携带 `trace_id`，`Sensitive()` 兜底防密钥入日志            |
| `internal/apperr`           | 领域错误分型（nonce / funds / node / already-known 等）+ `IsRetryable` 语义，统一 `errors.Is/As` 判错 |
| `internal/registry`         | `RWMutex` 保护的地址订阅表；缓冲 16 的 channel；`select/default` 丢弃慢消费者且**不 close**           |
| `internal/audit`            | 基于 `chain.Client` 窄接口的"本期是否收过款"用例，配 `chain.Fake` 零网络测试                          |
| `deploy/docker-compose.yml` | postgres / redis / geth 三服务 healthcheck；密码走环境变量插值，端口只绑定 `127.0.0.1`                |

### RPC 与链访问

| 包                                | 能力                                                                                                       |
| --------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `internal/rpc`                    | 全局 + 每端点两级令牌桶；只读方法白名单重试（最多 3 次）；指数退避 + 抖动；批量调用按 id 匹配              |
| `internal/chain/eth`（reader）    | 强制显式区块号；`LatestSnapshot` 一次固定块高；`BalanceAt/CodeAt/NonceAt/PendingNonceAt/TransactionByHash` |
| `internal/chain/eth`（batch）     | `BalancesAt` 批量余额，批次大小可配（默认 100），逐元素定位失败地址                                        |
| `internal/chain/eth`（subscribe） | `SubscribeFilterLogs` + 断线重新拨号、指数退避重订阅、消费 `sub.Err()`、ctx 取消后 goroutine 全退出        |

### 交易构造与广播

| 能力           | 说明                                                                                      |
| -------------- | ----------------------------------------------------------------------------------------- |
| type 2 交易    | `DynamicFeeTx` + `LatestSignerForChainID`（EIP-155），私钥只作参数传入                    |
| 收据轮询状态机 | `Pending → Included → Confirmed → Finalized`，先密后疏轮询，超时返回 `ErrTxStatusUnknown` |
| RBF            | `SpeedUp` / `Cancel` 同 nonce 提高 gas 重签重发                                           |
| chainID 校验   | 广播前 `VerifyChainID` 对比节点与配置                                                     |
| nonce 调度     | `NonceManager` 串行分配 + `Dispatcher` 单 worker；持久化后端尚未落地（见进度区）          |

### 监控与索引

| 包                             | 能力                                                                                                  |
| ------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `internal/monitor`（filter）   | `IsLargeTransfer` 阈值判定、`ThresholdFromTokens` 精度换算，表驱动边界测试                            |
| `internal/monitor`（watcher）  | `Targets` 配置驱动的多目标监听，每目标一 goroutine，`errgroup` 统管生命周期                           |
| `internal/monitor`（backfill） | `lastProcessed` 游标 + `txHash+logIndex` 去重键，订阅断流后补扫区间                                   |
| `internal/indexer`             | 分批扫描、批次内 `parent_hash` 连续性校验、数据与游标同事务提交、重组检测与回滚重扫（深度上限可配）   |
| `internal/store`               | `blocks/transfers/scan_cursor` 批量 upsert；唯一约束兜底重复写入；游标启动自检；`RollbackTo` 原子回滚 |
| `internal/api`                 | T6.4 只读查询 API：参数校验（400 + 明确原因）、keyset 游标分页、`/meta` 索引进度；与索引器同进程 |
| `migrations/`                  | 5 张表：`blocks` / `transfers` / `scan_cursor` / `outbox` / `alerts`，含 down 脚本                    |

> `cmd/indexer` 已可运行：先 `make migrate` 建表，再 `make run-indexer`（同进程带起查询 API，见 `docs/T6.4-query-api.md`）。
> 集成测试在 `DATABASE_URL` / `RPC_URL` 未设置时自动 skip；单元测试零外部依赖。

**尚未实现**（T7.x、T8.2–T8.4、T9.x 等）见[进度追踪](#进度追踪)；其中 `internal/alert`、`internal/risk`、`internal/chain/ethereum` 目前为空目录。

---

## 常用命令

| 命令                           | 作用                                                       |
| ------------------------------ | ---------------------------------------------------------- |
| `make up` / `make down`        | 起停本地依赖（数据卷保留）                                 |
| `make down-v`                  | 连数据卷一起删（改了 initdb 脚本后用）                     |
| `make test` / `make test-race` | 单元测试 / 带竞态检测                                      |
| `make cover`                   | 覆盖率报告                                                 |
| `make lint`                    | `gofmt` + `go vet` + `golangci-lint`                       |
| `make accounts`                | 打印 geth dev 账户地址并写入 `.env`                        |
| `make rpc`                     | 手动发一条 JSON-RPC 请求                                   |
| `make verify`                  | 验收检查：三服务 healthy + RPC 返回 result + DB/Redis 可连 |

---

## 进度追踪

> 图例：`[x]` 已完成（实现 + 验收测试齐备） · `[~]` 部分实现（有代码，未达验收或未接线） · `[ ]` 未实现
> 最近核查：2026-12-10（`go build ./...`、`go test ./...`、`go test -tags integration ./internal/indexer/` 全部通过）

```text
P0 [x]T0.1 [x]T0.2 [x]T0.3 [x]T0.4
P1 [x]T1.1 [x]T1.2 [x]T1.3 [x]T1.4
P2 [x]T2.1 [x]T2.2 [x]T2.3
P3 [x]T3.1 [x]T3.2 [x]T3.3
P4 [x]T4.1 [~]T4.2 [~]T4.3
P5 [x]T5.1 [x]T5.2 [~]T5.3 [x]T5.4
P6 [x]T6.1 [x]T6.2 [x]T6.3 [x]T6.4
P7 [ ]T7.1 [ ]T7.2 [ ]T7.3
P8 [~]T8.1 [ ]T8.2 [ ]T8.3 [ ]T8.4
P9 [ ]T9.1 [ ]T9.2 [ ]T9.3 [ ]T9.4
```

### 部分实现（4 项）

| 任务                  | 已有                                                                           | 缺口                                                                                                            |
| --------------------- | ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------- |
| T4.2 多地址多合约监听 | `internal/monitor/watcher.go`                                                  | `Target.MinAmount` 仍是占位字段且未使用；无 watcher 测试；未接入 `cmd/monitor`                                  |
| T4.3 订阅断流兜底     | `internal/monitor/backfill.go`（含 `txHash+logIndex` 去重键）                  | 无测试；未接入 `cmd/monitor`，运行态没有补扫链路                                                                |
| T5.3 nonce 分配器     | `internal/wallet/nonce.go`、`dispatcher.go`                                    | 无测试；`NonceStore` 无 Redis/PG 实现，"重启不回退"未落地                                                       |
| T8.1 ChainDriver 抽象 | `internal/chain/client.go` 的 4 方法 `Client` 接口 + `internal/chain/eth` 实现 | 缺 `driver.go` 与 `Name/GetBlock/SendTx/Health`；`internal/chain/ethereum/` 为空；写交易仍散在 `eth` 包自由函数 |

### 未实现（10 项）

| 任务                             | 预期产物                                                           |
| -------------------------------- | ------------------------------------------------------------------ |
| T7.1 HD 钱包派生                 | `internal/wallet/hd.go`（BIP39/BIP32）                             |
| T7.2 信封加密                    | `internal/wallet/envelope.go`（AES-256-GCM + keyID）               |
| T7.3 风控闸门                    | `internal/risk/gate.go`、`rules.go`                                |
| T8.2 告警状态机                  | `internal/alert/state.go`                                          |
| T8.3 Transactional Outbox 派发器 | `internal/alert/outbox.go`（`outbox` 表已存在）                    |
| T8.4 三通道告警分发              | `internal/alert/dispatch.go`（WS / Webhook / Kafka）               |
| T9.1 指标与看板                  | `internal/metrics/`、`deploy/prometheus.yml`、Grafana 面板         |
| T9.2 性能优化报告                | `docs/perf.md`（benchstat 前后对比）                               |
| T9.3 安全检查清单                | `docs/security-checklist.md` + `govulncheck`                       |
| T9.4 CI/CD 与发布预案            | `.github/workflows/ci.yml`、多阶段 `Dockerfile`、`docs/runbook.md` |

> `internal/alert/`、`internal/risk/`、`internal/chain/ethereum/` 目前是空目录（仅占位，Git 不跟踪）。
