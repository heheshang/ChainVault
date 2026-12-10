# ChainVault · 从 0 到 1 任务蓝图

> 依据：《Web3 全栈开发与企业级实战培训教程 · 专题一 区块链基础与 Go 后端工程》（王贵清 著）
> 目标系统：**链上资产监控与告警后端**（多链接入 → 索引 → 钱包签名 → 风控 → 告警分发 → 生产可观测）
> 工作方式：**你写代码，我校验。我不改你的文件**，只给验收判定、问题定位、可选的骨架示例。

---

## 0. 起始状态核对（已实测）

| 项目   | 状态                                          |
| ------ | --------------------------------------------- |
| Go     | `go1.27.1 darwin/arm64` ✅（文档要求 1.27.x） |
| Docker | `29.7.0` ✅                                   |
| 模块   | `github.com/kiven/chain/vault` ✅ 已 init     |
| 代码量 | 仅 `go.mod`，零代码                           |
| `psql` | 未安装 ❌ → 数据库走 Docker，无需装本地客户端 |
| Git    | 尚未 `git init` ❌ → T0.1 第一件事            |

---

## 1. 目标架构（先看骨架，再逐格填满）

```
接入层 ── 协议适配层 ── 状态协调层 ── 存储层 ── 告警层
(多链节点)  (Driver 抽象)   (缓存/nonce)   (PG)    (WS/Webhook/Kafka)
```

对照目录（**建议**，你可以调整，但调整后请告知我，我校验时按你的结构走）：

```
ChainVault/
├── cmd/
│   ├── monitor/          # 主服务：订阅 + 告警
│   ├── indexer/          # 索引器：扫块入库
│   └── walletd/          # 钱包服务：派生地址 / 签名
├── internal/
│   ├── config/           # 配置加载与校验
│   ├── logx/             # slog 封装（traceID 贯穿）
│   ├── chain/            # ChainDriver 接口（业务动词）
│   │   ├── ethereum/     # EthereumDriver 实现
│   │   └── cosmos/       # 预留（第 11 章之后再动）
│   ├── rpc/              # 限流 + 退避重试的 JSON-RPC 客户端
│   ├── evm/              # 交易/日志/ABI 解码等纯函数
│   ├── registry/         # 并发安全订阅注册表
│   ├── indexer/          # 区块扫描器 + 游标
│   ├── store/            # PostgreSQL 仓储
│   ├── wallet/           # HD 派生 + 信封加密
│   ├── risk/             # 风控闸门
│   └── alert/            # 状态机 + 分发通道
├── migrations/           # SQL 迁移
├── deploy/               # docker-compose / Dockerfile / prometheus.yml
├── docs/                 # 本文件 + ADR
└── Makefile
```

**分层原则**（文档 1.4）：**改动的理由不同，才分成两层**。别为"看起来专业"拆五层。

---

## 2. 技术选型（建议，含理由）

| 用途          | 选型                                                                              | 理由                                                                        |
| ------------- | --------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| 链交互        | `github.com/ethereum/go-ethereum`                                                 | 参考实现本身，ethclient/types/crypto 可直接读源码                           |
| 数据库驱动    | `github.com/jackc/pgx/v5` + `pgxpool`                                             | 比 `database/sql` 少一层反射，原生支持 `COPY`/`pgx.Batch`，索引入库是热路径 |
| 并发编排      | `golang.org/x/sync/errgroup`                                                      | 文档 5.2 主线                                                               |
| 限流          | `golang.org/x/time/rate`                                                          | 令牌桶，容许突发                                                            |
| 缓存/分布式锁 | `github.com/redis/go-redis/v9`                                                    | nonce 分配器、频控令牌桶                                                    |
| BIP39/BIP32   | `github.com/tyler-smith/go-bip39` + `github.com/btcsuite/btcd/btcutil/hdkeychain` | 注意 hdkeychain 已迁到 `btcutil` 子包                                       |
| 指标          | `github.com/prometheus/client_golang`                                             | 第 12 章                                                                    |
| 日志          | 标准库 `log/slog`                                                                 | 无第三方依赖，结构化                                                        |
| 断言          | `github.com/stretchr/testify`（可选）                                             | 表驱动测试可省样板；不想引依赖就用标准库                                    |

**开发链**：先用本地 **geth dev 模式**（`docker run ethereum/client-go --dev`），不烧钱、不限流、可随时重置；第 8 章后期再切 Sepolia 验证真实链路。

> 为什么不直接用 Sepolia：公共端点有限流、水龙头要申请、区块要等。dev 链能让你把"构造→签名→广播→确认"在秒级迭代几十遍。真实网络的差异（重组、限流、确认延迟）留到 T8.3。

---

## 3. 任务总览（10 个阶段 / 38 个任务）

| 阶段 | 主题               | 任务数 | 对应章节 |
| ---- | ------------------ | ------ | -------- |
| P0   | 工程基线           | 4      | 1.4、5.1 |
| P1   | 密码学与链数据模型 | 4      | 2、3、4  |
| P2   | Go 工程能力        | 3      | 5        |
| P3   | 网络与 RPC 客户端  | 3      | 6、7     |
| P4   | 实时监听主链路     | 3      | 7        |
| P5   | 交易签名与广播     | 4      | 8        |
| P6   | 索引与存储         | 4      | 9        |
| P7   | 钱包与密钥安全     | 3      | 10       |
| P8   | 整合成系统         | 4      | 11       |
| P9   | 生产化             | 4      | 12       |

**工作量标记**：`S` 半小时级 · `M` 半天级 · `L` 一天以上（不是时间承诺，只是相对体量）

---

## P0 · 工程基线

> 这一阶段不产出业务价值，但决定后面 34 个任务的手感。**不要跳过**。

### T0.1 仓库骨架与提交纪律（S）

- **产出**：`git init`、目录树、`.gitignore`（忽略 `.env`、`bin/`、`*.test`、`coverage.out`）、`README.md`（一句话定位 + 启动方式）
- **验收**：
  - `git log --oneline` 至少一条提交
  - `git status` 干净
  - `.env` 未被跟踪：`git check-ignore -v .env` 有输出
- **坑**：`.gitignore` 要在第一次提交**之前**写好，否则密钥进过历史就洗不掉（文档 1.4 风险提示）
- **自问**：为什么 `go.sum` 必须进版本库，而 `.env` 绝不能进？

### T0.2 配置加载与启动前校验（M）

- **产出**：`internal/config/config.go` + `config_test.go`
- **要求**：
  - 全部配置从环境变量读，结构体 + `Load()` 返回 `(*Config, error)`
  - 启动即校验：RPC URL 非空、chainID 与 URL 不矛盾、阈值 > 0、监听地址格式合法（`common.IsHexAddress` + EIP-55 校验）
  - 缺关键项 → 启动失败并打印**哪一项缺**，绝不用零值硬跑
- **验收**：
  - `go test ./internal/config/ -v` 覆盖：全合法 / 缺 RPC URL / 地址格式错 / 阈值负数 4 个用例
  - 空环境跑 `go run ./cmd/monitor` 退出码非 0，错误信息指出缺失项
- **坑**：`os.Getenv` 返回空串，`"0"` 和 `""` 含义不同；布尔与数字要显式 `strconv` 解析并报错
- **自问**：配置校验放在 `Load()` 里，还是放在 `main()` 里？两者各把什么责任划给了谁？

### T0.3 结构化日志与链路追踪最小实现（M）

- **产出**：`internal/logx/logx.go`
- **要求**：
  - 基于 `log/slog`，JSON handler，支持 level 从环境变量调
  - 提供 `WithTrace(ctx)` / `TraceFrom(ctx)`：用 `context.Context` 携带 traceID，`main` 入口生成，出站 RPC 与落库日志自动带上
  - 封装 `logx.Error(err, msg, kv...)`，统一把 `error` 拆成 `err` + `err_type` 两个字段
- **验收**：跑一个打印日志的小程序，输出是**单行合法 JSON**，`jq .` 能解析，含 `trace_id`
- **坑**：slog 的 `slog.Group` 用错会嵌套两层；不要把整个结构体 `Any()` 进去打日志（体积爆炸 + 泄密）
- **自问**：为什么"日志里禁止出现私钥/助记词"要写成代码层面的约束，而不是靠自觉？

### T0.4 本地依赖编排（M）

- **产出**：`deploy/docker-compose.yml`、`Makefile`、`.env.example`
- **要求**：
  - 三个服务：`postgres:17-alpine`、`redis:7`、`geth --dev`（暴露 8545，`--http.api eth,net,web3,debug`）
  - `Makefile` 至少：`up` / `down` / `test` / `lint` / `run` / `migrate`
  - `.env.example` 里只放占位值，真实 `.env` 本地生成
- **验收**：
  - `make up` 后 `docker compose ps` 三个服务 healthy
  - `curl -s -X POST -H 'Content-Type: application/json' --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' http://localhost:8545` 返回 `result`
  - `make down` 干净停止
- **坑**：geth dev 模式默认账户预充值，但**每次重启链就重置**——需要固定测试账户时，用 `--dev.period 1` 并记录助记词到本地 `.env`（**绝不提交**）
- **自问**：`docker compose` 里数据库密码用环境变量插值和硬编码，安全边界差在哪？

**P0 通关标准**：`make up && make test && make lint` 三条命令全绿，`git log` 有 4 次以上语义化提交。

---

## P1 · 密码学与链数据模型

> 这一阶段的产物**全部是纯函数**，不碰网络。这是全项目最该被测试覆盖的部分。

### T1.1 地址派生与 EIP-55 校验（M）

- **对应**：2.3、2.4
- **产出**：`internal/evm/address.go` + `address_test.go`
- **要求**：
  - 私钥 → 公钥 → `Keccak256(pubkey[1:])` 末 20 字节 → 地址
  - `ChecksumEIP55(addr) (string, bool)`：自己实现一遍大小写混排算法，不要直接调 `addr.Hex()` 蒙过去
  - 拒绝：长度不对、非 hex、全小写以外的不合法校验和
- **验收**：
  - 用**独立工具**生成 3 组对照（`cast wallet address --private-key 0x...` 或 ethers.js），你的输出必须逐字符一致。**不要凭记忆写测试向量**
  - 篡改校验和里任意一个字母的大小写 → `ChecksumEIP55` 返回 `false`
  - 表驱动 ≥5 个用例，含"0x 前缀缺失"、"39 位长度"
- **坑**：以太坊用 **Keccak-256**，不是标准 SHA3-256（文档 2.1 深入推导，两者输出不同，混用地址全错）；`crypto.PubkeyToAddress` 已经做了 `[1:]` 去前缀，别重复截
- **自问**：EIP-55 只是大小写约定，它**能**防住什么、**不能**防住什么？

### T1.2 签名与公钥恢复（M）

- **对应**：2.3、专题演练 2
- **产出**：`internal/evm/sign.go` + `sign_test.go`
- **要求**：对消息哈希签名 → 从签名恢复公钥 → 比地址；再构造"消息被改一个字节"的反例
- **验收**：
  - `recovered == addr: true`；改消息后为 `false`（两个子测试）
  - `go test -race` 通过
- **坑**：`crypto.Sign` 只接受 **32 字节哈希**，直接喂原文会 panic；返回的 V 是 **0/1**，不是 27/28；`SigToPub` 要 **65 字节** `[R||S||V]`
- **自问**（文档原题）：为什么是"恢复公钥再比地址"，而不是"拿地址直接验签"？

### T1.3 最简 PoW 链（M）

- **对应**：3.2、专题演练 3
- **产出**：`internal/blockchain/pow.go` + `pow_test.go`（**教学代码，不进主链路**，放在独立包里便于以后删）
- **要求**：`Block{PrevHash, Data, Nonce, Hash}` + `mine(b, difficulty)` + `ValidateChain([]Block) error`；串 3 块
- **验收**：
  - `difficulty=20` 秒级出块；`21` 耗时约为 `20` 的 2 倍（跑 3 次取中位数，打印到测试日志）
  - 改第一块 `Data` 后 `ValidateChain` 返回错误，且错误信息指出**从第几块开始失效**
  - `Nonce` 用 `uint64`
- **坑**：`fmt.Sprint(nonce)` 拼哈希是教学简化，真实现要用定长字节；固定难度 = 没设防（文档已注明）
- **自问**：难度调整机制缺失，会让"算力暴涨"演变成什么具体后果？

### T1.4 Transfer 事件解码（L）

- **对应**：4.4、专题演练 4
- **产出**：`internal/evm/erc20.go` + `erc20_test.go` + `testdata/` 下存真实收据 JSON
- **要求**：
  - `transferEventID` = `Keccak256("Transfer(address,address,uint256)")`
  - `DecodeTransfer(log types.Log) (from, to common.Address, value *big.Int, err error)`
  - 严格校验：`len(Topics)==3`、`len(Data)==32`、`Topics[0]` 匹配；不符就报错，**不许静默跳过**
  - 精度换算：`FormatAmount(v *big.Int, decimals uint8) string`（USDT 6 位、ETH 18 位）
  - 收入至少 **5 条真实收据**（Sepolia 或主网，从浏览器拷 JSON），做表驱动测试
- **验收**：
  - 5 条样本的 `from/to/value` 与区块浏览器显示**完全一致**
  - 构造 4 个畸形用例（topics 少一个、Data 31 字节、topic0 不匹配、value 溢出）→ 全部返回错误
  - 覆盖"一笔交易里夹 3 个 Log，只有 2 个是 Transfer"的场景，验证按 `Topics[0]` 过滤而非按下标
- **坑**：`Topics[1][12:]` 取末 20 字节（高 12 字节补零）；金额是**最小单位整数**，忘了除精度是全教程最高发的错；同一收据里可能混着 `Approval` 事件，按 topic0 过滤
- **自问**（文档原题）：为什么 `from/to` 在 topic 里是 32 字节而不是 20 字节？

**P1 通关标准**：`go test ./internal/evm/... -race -cover` 覆盖率 ≥ 80%，且所有畸形输入都有测试。

---

## P2 · Go 工程能力

### T2.1 错误分型与可重试语义（M）

- **对应**：5.3
- **产出**：`internal/apperr/errors.go` + 测试
- **要求**：
  - 领域错误类型：`ErrNonceConflict`、`ErrInsufficientFunds`、`ErrNodeUnavailable`、`ErrAlreadyKnown`
  - 每种错误带 `Retryable() bool`，用 `errors.Is/As` 可判定
  - 包装约定：`fmt.Errorf("...: %w", err)`，禁止字符串匹配判错
- **验收**：
  - `errors.Is(Translate(rpcErr), ErrNonceConflict)` 在模拟 RPC 错误串下成立
  - 表驱动覆盖：超时/503/余额不足/nonce too low/already known 五类映射
  - 全局 `grep -rn 'panic(' internal/` 只在 `main` 与测试里出现
- **坑**：`errors.Is` 对自定义结构体需要实现 `Is()` 或 `Unwrap()`；`context.Canceled` 和 `DeadlineExceeded` 要区分（前者是人主动取消，不该重试）
- **自问**：为什么"超时"归为可重试，"余额不足"归为不可重试？各自盲目重试的后果是什么？

### T2.2 并发安全的监听注册表（L）

- **对应**：5.2、专题演练 5
- **产出**：`internal/registry/registry.go` + 并发测试
- **要求**：
  - `Subscribe(addr) <-chan Event`、`Unsubscribe(addr)`、`Broadcast(ev)`
  - `sync.RWMutex` 护 `map`；带缓冲 channel（16）；`Broadcast` 用 `select/default` 丢弃慢消费者
  - **不 close 订阅者的 channel**（文档明确指出的 panic 源）
- **验收**：
  - `go test -race ./internal/registry/` 零报错
  - 并发测试：50 个 goroutine 同时订阅/退订/广播，跑 1000 轮，`-race` 通过
  - `Unsubscribe` 后再 `Broadcast`，该地址收不到（用 `select` + `time.After` 断言）
  - 有一个测试证明"慢消费者不会阻塞 Broadcast"（一个订阅者不读，其他订阅者仍按时收到）
- **坑**：map 零值不能写；退订时 close 会撞"send on closed channel"；`RWMutex` 在 `Broadcast` 里用读锁，但 `Subscribe` 用写锁
- **自问**（文档原题）：百万订阅量时这套设计的瓶颈在哪一层？换什么结构？

### T2.3 接口隔离与测试桩（M）

- **对应**：5.4
- **产出**：`internal/chain/client.go`（接口定义）+ `internal/chain/fake.go`（测试桩）
- **要求**：
  - 接口只放业务真正要用的方法（先 4 个：`BlockNumber`、`BalanceAt`、`FilterLogs`、`SubscribeFilterLogs` 的**简化形态**）
  - 接口定义放在**使用方**（用例层），不放实现旁边
  - fake 实现可注入延迟、可注入错误、可脚本化返回序列
- **验收**：
  - 有一个业务函数（比如"判断某地址本期是否收过款"）能在**不连节点**的情况下被完整测试
  - `go test ./...` 全程零网络调用（用 `-run` 跑通、断网也能过）
- **坑**：为了"测试方便"把接口塞成 20 个方法，是反模式；接口方法名用**业务动词**（`Transfers`），不是协议动词（`eth_getLogs`）——文档 11.2 明确要求
- **自问**：为什么接口放在用例层，而不是实现层？这给"以后换节点厂商"留下了什么？

**P2 通关标准**：`go vet ./...` 零输出、`go test -race ./...` 全绿。

---

## P3 · 网络与 RPC 客户端

### T3.1 限流 + 退避重试的 JSON-RPC 客户端（L）

- **对应**：6.3、专题演练 6
- **产出**：`internal/rpc/client.go` + `client_test.go`
- **要求**：
  - `rate.Limiter` 全局 + 每端点两级限流，参数可配
  - 重试策略：仅对 `DeadlineExceeded` / `503` / `429` / 连接重置重试，**只读方法白名单**，最多 3 次
  - 指数退避 + 抖动（`backoff + rand(backoff/2)`）
  - 所有调用带 `ctx`，超时默认 3s
- **验收**：
  - 用 `httptest.Server` 造"前 2 次 503、第 3 次成功"→ 最终成功且总耗时落在退避区间内
  - 并发 100 个请求 + 极低限额 limiter → 没有请求被永久丢弃、没有超发（服务端计数器 ≤ 限额×时间窗）
  - 非白名单方法（`eth_sendRawTransaction`）遇超时**不重试**
- **坑**：`time.Sleep` 不理会 ctx，要用 `select { case <-ctx.Done(): ... case <-time.After(d): }`；退避基数过大会在节点故障时把服务拖死；`http.Client` 默认 `MaxIdleConnsPerHost=2`，高并发下疯狂重建连接
- **自问**（文档原题）：退避为什么必须加抖动？不加会出什么现象？

### T3.2 链上状态读取封装（M）

- **对应**：7.2
- **产出**：`internal/chain/eth/reader.go`
- **要求**：
  - 封装 `BlockNumber` / `BalanceAt` / `CodeAt` / `PendingNonceAt` / `TransactionByHash`
  - **所有查询强制显式区块号**（`*big.Int` 或 `uint64`），禁止传 `nil`；要"最新"就显式写 `LatestSnapshot(ctx)`，内部**一次调用内固定同一个块号**
- **验收**：
  - 一个测试证明：同一次"快照"读 3 个地址余额，全部落在同一个块高（用 fake client 记录调用参数断言）
  - 读不存在的合约地址返回空 code 而非错误
- **坑**：`nil` 表示"最新"，两次查询之间链会前进，拼出来的数据时间点不一致（文档 7.2）；历史余额需要归档节点，普通全节点查不到旧状态
- **自问**：做"资产快照"功能前，必须先向运维/供应商确认哪一件事？

### T3.3 批量请求与性能对比（M）

- **对应**：7.4、12.1
- **产出**：`internal/chain/eth/batch.go` + `bench_test.go`
- **要求**：
  - `BalancesAt(ctx, addrs, blockNum)` 用 `rpc.BatchCallContext` 合并
  - 批次大小可配（默认 100），失败重试粒度 = 批次
- **验收**：
  - `go test -bench=BenchmarkBalances -benchmem` 出两份数据：逐个调 vs 批量调，QPS 差距写进提交说明
  - 批次里有 1 个失败时，能定位到具体是哪个地址失败（`BatchElem.Error` 逐项检查）
- **坑**：批量不是越大越好，会撞响应体上限；`BatchCallContext` 的错误是**逐元素**的，不看就当成全成功
- **自问**：文档说"优化先砍调用次数，再谈单次速度"，为什么顺序不能反？

**P3 通关标准**：能对着本地 dev 链跑出一个"100 地址余额查询耗时对比表"，批量比逐个至少快 5 倍（本地环境）。

---

## P4 · 实时监听主链路

### T4.1 单合约 Transfer 订阅（L）

- **对应**：7.3、专题演练 7
- **产出**：`internal/chain/eth/subscribe.go`、`internal/monitor/filter.go` + `filter_test.go`
- **要求**：
  - `SubscribeFilterLogs` + `ethereum.FilterQuery`（地址 + `Topics[0]`）
  - 阈值过滤抽成纯函数 `IsLargeTransfer(value *big.Int, threshold *big.Int) bool`
  - 断线自动重订阅（指数退避），`sub.Err()` 必须消费
- **验收**：
  - 表驱动 3 个用例：刚好达阈值 / 超阈值 / 低于阈值
  - `100000 * 10^6 = 100000000000` 换算正确（写死在测试里，不许算错）
  - 手动 `docker restart` geth → 客户端自动重连，日志里能看到重连次数与间隔
  - `ctx` 取消后 goroutine 全部退出（用 `goleak` 或自己加 WaitGroup 断言）
- **坑**：`sub.Err()` 不读会导致订阅 goroutine 泄漏；地址写错会静悄悄监听空气；全链 Transfer 量极大，必须早过滤
- **自问**（文档原题）：监听全链 vs 监听特定地址，资源差在哪几个维度？

### T4.2 多地址多合约监听（M）

- **对应**：5.2、7.3
- **产出**：`internal/monitor/watcher.go`
- **要求**：配置驱动的监听列表，每个目标一个 goroutine（`errgroup` 统管），事件汇入一个 channel
- **验收**：
  - 配置文件加/删一个地址，**不改代码**即生效（重载或重启均可）
  - 一个订阅失败不影响其他订阅继续工作（用 fake 注入单点失败验证）
  - `errgroup.WithContext` 下任一失败能触发整体优雅退出，且不留悬挂 goroutine
- **坑**：Go 1.22 后 `addr := addr` 可省，但团队协作建议保留；谁退出、退出时谁关 channel 必须写在注释里
- **自问**：文档说"channel 不是必选项"，什么场景下共享内存加锁比 channel 更直白？

### T4.3 订阅断流兜底（L）

- **对应**：7.3、9.2
- **产出**：`internal/monitor/backfill.go`
- **要求**：
  - 记录"已处理到的最新区块"，重连后自动用 `eth_getLogs` 补 `[lastProcessed+1, latest]` 区间
  - 去重键：`txHash + logIndex`，订阅与补扫两条来路写同一个 key
- **验收**：
  - 人为断流 2 分钟后恢复，缺失的转账**全部补齐且无重复**（用本地 dev 链造 100 笔转账做验证）
  - 补扫区间可配置上限（防一次拉太多被限流）
- **坑**：只靠订阅必留盲区；补扫和订阅可能同时到同一条日志，去重键必须提前定好
- **自问**：为什么"订阅为主、扫描兜底"是两条腿，而不是二选一？

**P4 通关标准**：本地链上发 100 笔转账，监听服务能完整捕获、断流后不丢不重。

---

## P5 · 交易签名与广播

> 从这里开始涉及**真实资产**。即使测试网，也按主网纪律写。

### T5.1 交易构造与离线签名（L）

- **对应**：8.1、8.3
- **产出**：`internal/chain/eth/txbuild.go` + 测试
- **要求**：
  - 用 **type 2** `DynamicFeeTx`（`GasFeeCap` / `GasTipCap`），不用 Legacy
  - `types.LatestSignerForChainID(chainID)` 实现 EIP-155
  - 签名函数签名形如 `Sign(tx *types.Transaction, key *ecdsa.PrivateKey) (*types.Transaction, error)`，**私钥只作为参数传入，不落在任何结构体字段里**
- **验收**：
  - 签好的交易 `MarshalBinary` 后可被 `types.Sender(signer, tx)` 反解出**正确发送方地址**
  - 用 chainID=1 签的交易，用 chainID=8453 的 signer 反解 → 失败（重放保护生效）
  - 有一个测试断言：结构体 `%+v` 打印输出里**不含私钥 hex**
- **坑**：`LegacyTx` + `LatestSignerForChainID` 混用会在某些链上广播失败；type 1/2 的 signer 不同；私钥打印到日志就等于泄露
- **自问**（文档原题）：EIP-155 到底把什么字段编进了签名，从而阻止跨链重放？

### T5.2 广播与收据轮询状态机（L）

- **对应**：8.4、专题演练 8
- **产出**：`internal/chain/eth/send.go`
- **要求**：
  - `WaitReceipt(ctx, hash, timeout)`：**先密后疏**（1s→3s→10s），必须有超时上限
  - 四阶段状态：`Pending → Included → Confirmed(N) → Finalized`，对外暴露清楚
  - 超时后返回明确错误（`ErrTxStatusUnknown`），交给对账，**不无限等**
- **验收**：
  - 本地链上发一笔，状态依次跃迁，日志可见四个阶段
  - 构造一笔永远不上链的交易（gas 太低）→ `timeout` 后返回 `ErrTxStatusUnknown`，进程不卡死
  - 收到 `already known` 时**不重试**，转去查池子
- **坑**：`SendTransaction` 只代表进池，不代表上链；`receipt == nil` 且 `err == nil` 是正常态（还在池里），不是失败
- **自问**（文档原题）：`SendTransaction` 返回 `already known` 说明什么？正确处理是什么？

### T5.3 nonce 分配器与单地址串行派发（L）

- **对应**：8.2
- **产出**：`internal/wallet/nonce.go`、`internal/wallet/dispatcher.go`
- **要求**：
  - Redis `INCR` 原子分配（或 PG 唯一约束兜底）
  - `localNonce = max(chainPending, localUsed) + 1`，单地址**串行**派发（队列 + 单 worker）
  - 分配前对一次链上 nonce，确认时再对一次；对不上就停并告警，**不盲发**
- **验收**：
  - 并发 20 个 goroutine 同时请求 nonce → 分配结果**无重复、无空洞**
  - 模拟"链上 nonce 比本地大 3"→ 分配器能自愈对齐并记录一条 warn 日志
  - 重启后不产生 nonce 回退（Redis 持久化或 DB 落地）
- **坑**：`pending` 与 `latest` 语义不同；两 goroutine 抢同一 nonce 会一个成功一个 `nonce too low`；"广播了但结果未知"是最烧脑的一格
- **自问**：为什么方案是"单派发器串行化"而不是"分布式锁 + 并发发"？后者的失败模式是什么？

### T5.4 RBF 加速/取消 与 链 ID 双校验（M）

- **对应**：8.2、8.3
- **产出**：扩展 `txbuild.go` + `send.go`
- **要求**：
  - `SpeedUp(ctx, hash, extraTip)`：同 nonce、更高 `GasTipCap`/`GasFeeCap`（至少 +10%），重签重发
  - `Cancel(ctx, hash)`：同 nonce、`to = self`、`value = 0`、更高 gas
  - 广播前校验目标节点 `eth_chainId` 与配置一致，不一致直接拒绝
- **验收**：
  - 卡住的交易能被成功替换，且旧哈希最终 `receipt == nil`、新哈希 `status == 1`
  - 配错 chainID（把 8453 配成 1）→ 启动或广播前**直接失败**，并说明哪两个值不一致
- **坑**：替换交易 gas 涨价不足会被节点拒绝；`Cancel` 必须同 nonce 才有效
- **自问**：为什么 chainID 校验要落在"签名"和"广播前"两层，而不是一层就够？

**P5 通关标准**：在 dev 链完成"构造→签名→广播→卡住→RBF 加速→确认"全流程，且 nonce 在高并发下零冲突。

---

## P6 · 索引与存储

### T6.1 数据库 Schema 与迁移（M）

- **对应**：9.2、9.4
- **产出**：`migrations/0001_init.sql` + `internal/store/schema_test.go`
- **要求**（表结构建议）：
  - `blocks(number PK, hash, parent_hash, ts timestamptz)`
  - `transfers(tx_hash, log_index, block_number, from_addr, to_addr, token, value numeric(78,0), ts, PK(tx_hash, log_index))`
  - `scan_cursor(shard PK, scanned_block, confirmed_block, updated_at)`
  - `outbox(id bigserial, aggregate_id, payload jsonb, status, created_at, UNIQUE(aggregate_id))`
  - `alerts(id, dedup_key UNIQUE, address, tx_hash, amount numeric(78,0), state, created_at, updated_at)`
  - `from`**/**`to` **是 SQL 保留字**，列名必须用 `from_addr`/`to_addr`
- **验收**：
  - `make migrate` 幂等（跑两次不报错）
  - `EXPLAIN ANALYZE` 一条"按地址 + 时间范围查转账"，走索引、无 Seq Scan
  - 重复插同一条 `(tx_hash, log_index)` → 唯一约束报错（不是静默覆盖）
- **坑**：金额用 `numeric(78,0)` 存 uint256，**绝不用 float**；`timestamptz` 不是 `timestamp`；迁移脚本要能回滚
- **自问**：为什么 token 转账金额不能用 `bigint`？上限在哪？

### T6.2 区块扫描器与游标（L）

- **对应**：9.2、专题演练 9
- **产出**：`internal/indexer/scanner.go` + 集成测试
- **要求**：
  - 从 `scan_cursor` 读起点，每 1000 块一批，逐块拉日志解析入库
  - **游标推进与数据写入必须在同一个事务**
  - 批次大小、并发度可配置
- **验收**：
  - 扫两批后无重复入库（`SELECT count(*)` 与唯一约束一致）
  - `kill -9` 进程后重启，续扫起点正确（**不丢不重**，这是我重点看的一条）
  - 中途注入一次 DB 错误 → 事务回滚、游标不超前
- **坑**：游标先动后写库 → 崩溃丢数据；先写库后动游标 → 崩溃重复（靠唯一约束兜住，但会更慢）。教科书答案是同事务
- **自问**（文档原题）：扫 2000 万区块，怎么并发又不被节点限流打死？

### T6.3 重组处理与双游标（L）

- **对应**：3.3、9.2
- **产出**：扩展 `scanner.go`
- **要求**：
  - 双游标：`scanned_block`（扫到哪）与 `confirmed_block`（确认到哪，落后 N 个块）
  - 检测到 `parent_hash` 不匹配 → 回滚到分叉点（按 block_number 删数据）→ 重扫
  - 回滚深度上限可配（默认 64）
- **验收**：
  - 在 dev 链上用 `debug_setHead` 或重启造一次重组 → 索引器自动回滚重扫，最终数据与链一致
  - 重组日志里能看出"分叉点区块号 + 回滚条数 + 重扫区间"
- **坑**：只按"最新块"判断到账，重组一来就误判；回滚无上限会一次删掉半张表
- **自问**：为什么"告警看确认位、报表看扫描位"是合理的分工？

### T6.4 查询 API（M）

- **对应**：9.4
- **产出**：`cmd/indexer/api.go` 或独立 `internal/api/`
- **要求**：`GET /transfers?address=&from=&to=&min_value=&limit=&cursor=`，游标分页（不是 offset）
- **验收**：
  - 分页翻到底不重不漏（用 3 页数据验证）
  - 非法参数（limit 超上限、地址格式错）返回 400 + 明确原因
  - 单请求 P99 在本地 < 50ms（用 `hey` 或 `wrk` 压一下，数据写进提交说明）
- **坑**：`OFFSET` 大页码会全表扫描；地址参数不做校验会变成 SQL 注入入口
- **自问**：为什么"索引里的余额"和"链上实时余额"必然不一致？界面上该怎么表达这件事？

**P6 通关标准**：索引器被 `kill -9` 十次，重启后数据始终"不丢不重"，重组能被自动修正。

---

## P7 · 钱包与密钥安全

### T7.1 HD 钱包派生（L）

- **对应**：10.1、专题演练 10
- **产出**：`internal/wallet/hd.go` + 对照测试
- **要求**：
  - BIP39 助记词 → seed → BIP32 主密钥 → 路径 `m/44'/60'/0'/0/i`
  - `DeriveAddress(seed, i) (common.Address, error)`，i 上限可配
  - 助记词**只在内存中出现**，函数返回后立即 `zeroize` 切片
- **验收**：
  - 同一助记词派生的前 3 个地址，与 `cast wallet derive` / ethers.js **逐字符一致**（自己生成对照，别抄）
  - 有测试证明路径写错（比如 `m/44'/60'/0'/0` 少一级）会报错而不是静默返回错误地址
  - 全局 `grep` 确认助记词没有出现在任何日志/测试常量里（测试用固定助记词时标注 `// test-only, never fund`）
- **坑**：hardened 派生要 `index + hdkeychain.HardenedKeyStart`；`change` 段 0/1 含义别搞混；测试助记词一旦用过就必须废弃
- **自问**（文档原题）：为什么"助记词加密存储"仍然不够，还要 HSM/KMS + 多签？

### T7.2 信封加密与密钥版本（L）

- **对应**：10.2
- **产出**：`internal/wallet/envelope.go` + 测试
- **要求**：
  - AES-256-GCM：主密钥封 DEK，DEK 封私钥；输出 `{keyID, encDEK, nonce, ciphertext}`
  - `keyID` 能定位主密钥版本；支持解密旧版本密文
  - 主密钥从环境/KMS 读，**代码里零硬编码**
- **验收**：
  - 加密→解密→派生地址，与原文一致
  - 篡改密文任意 1 字节 → 解密失败（GCM 认证标签生效），**不会返回垃圾明文**
  - 密文里 `grep` 不到私钥任何 8 字节片段
  - 主密钥轮换后，旧 `keyID` 密文仍可解
- **坑**：GCM 的 nonce 重复使用 = 灾难；`Seal(nonce, nonce, ...)` 的 nonce 前置约定要统一；信封加密只保护静态存储，内存里仍是明文
- **自问**：为什么主密钥和数据密钥要分开？轮换时各自的成本差在哪？

### T7.3 风控闸门（L）

- **对应**：10.4
- **产出**：`internal/risk/gate.go` + `rules.go` + 测试
- **要求**：
  - 规则：单笔限额 / 日累计限额 / 黑白名单 / 频控（Redis 令牌桶）
  - `Check(ctx, req) (Decision, error)`，`Decision` 含 `Allow bool` + `HitRule string` + `Reason string`
  - 命中即拦截 + 留痕（结构化日志 + `risk_events` 表），支持人工复核
- **验收**：
  - 表驱动覆盖每条规则命中/不命中
  - 同一账户 1 秒内 100 笔请求 → 超出频控的被拒，且 `HitRule` 准确
  - 白名单地址即使超限额也放行（**规则优先级要有测试**）
  - 每条拦截都能回答"命中哪条规则、当时参数是多少"
- **坑**：规则优先级不定死，会出现"白名单被限额拦住"这种事；风控必须在**广播之前**，上链后没有刹车
- **自问**：为什么先做可解释的规则风控，再考虑模型风控？顺序反了会出什么问题？

**P7 通关标准**：一条出金请求从"派生地址 → 加密存私钥 → 风控判定 → 签名 → 广播"完整走通，且每一步都有测试。

---

## P8 · 整合成系统

### T8.1 ChainDriver 抽象与以太坊实现（L）

- **对应**：11.2
- **产出**：`internal/chain/driver.go`（接口）+ `internal/chain/ethereum/driver.go`
- **要求**（接口只放业务动词）：
  ```go
  type ChainDriver interface {
      Name() string
      SubscribeTransfers(ctx context.Context, f TransferFilter) (<-chan Transfer, error)
      GetBlock(ctx context.Context, n uint64) (*Block, error)
      SendTx(ctx context.Context, raw []byte) (TxHash, error)
      Health(ctx context.Context) error
  }
  ```
- **验收**：
  - 业务层代码**完全不 import** `go-ethereum`（`grep` 验证）——这是抽象是否成立的硬指标
  - 加一个"假的第二条链"实现（可以用 fake），业务层不改一行就能跑通
  - **试金石**（文档原话）：新增一条链时，需要改接口本身吗？需要 → 抽象漏了
- **坑**：把 `types.Log`、`common.Address` 泄到接口签名里，等于把以太坊焊死在业务层；方法名用 `eth_getLogs` 这种协议动词，业务层读起来别扭
- **自问**：为什么抽象只能"保守地在前几条真实链的差异里磨出来"，而不能一开始就设计"完备接口"？

### T8.2 告警状态机（L）

- **对应**：11.3、3.3
- **产出**：`internal/alert/state.go` + 状态迁移测试
- **要求**：
  - `DETECTED → CONFIRMING → CONFIRMED / REORGED`
  - 每条边必须回答两个问题：**谁触发**（哪个进程/事件）、**触发后谁清理**（定时器、已发告警）
  - 迁移原子性：DB 条件更新（`UPDATE ... WHERE state = $expected`），防两进程同时改
- **验收**：
  - 状态迁移全路径测试，含非法迁移（`CONFIRMED → DETECTED` 必须被拒）
  - 并发两个 worker 同时推同一告警 → 只有一次成功（乐观锁生效）
  - 重组时已 `CONFIRMED` 的告警转 `REORGED` 并发出"撤回"事件
- **坑**：没有属主的状态机会出现竞态；迁移后不清理会留下悬空定时器
- **自问**：为什么"撤回告警"本身也需要一条独立通道，而不是在原告警上打个标？

### T8.3 Transactional Outbox 派发器（L）

- **对应**：11.3
- **产出**：`internal/alert/outbox.go`
- **要求**：
  - 业务事务里同时写 `alerts` 与 `outbox`
  - 独立派发进程读 outbox（`FOR UPDATE SKIP LOCKED`），投递成功后置 `sent`，失败留队重试并计次
  - 派发端按 `dedup_key` 幂等
- **验收**：
  - 注入"写库成功、投递前崩溃"→ 重启后仍能投出去（不丢）
  - 注入"投递成功、置位前崩溃"→ 重启后不重复投（消费端幂等或去重表兜住）
  - 压测 1000 条 outbox，多 worker 并发消费无重复
- **坑**：outbox 表不做索引会全表扫；`SKIP LOCKED` 用不对会互相饿死；派发端不幂等 = 重复广播
- **自问**：Outbox 补的是哪个"原子性缺口"？它和"幂等重试 + N 确认"各自负责哪种崩溃？

### T8.4 三通道告警分发（L）

- **对应**：11.4、专题演练 11
- **产出**：`internal/alert/dispatch.go`、`deploy/docker-compose.yml`（补全）
- **要求**：
  - WebSocket（在线看板，允许丢）/ Webhook（企业 IM，至少一次 + 重试 + 死信）/ Kafka（审计，至少一次 + 持久化）
  - 投递语义在设计文档里写死；`dedup_key = txHash + logIndex + ruleID`
  - Webhook 失败重试 3 次后进死信表
- **验收**：
  - 端到端演练：dev 链发一笔超阈值转账 → 检测 → 入库 → WS 推送 → Webhook 收到，**记录全链路延迟**
  - 关掉 Webhook 接收端 → 重试 3 次 → 死信表有记录，主流程不阻塞
  - WS 客户端离线时，审计通道（Kafka/DB）**不丢**
- **坑**：三条通道共用一套重试逻辑会把看板拖死；不做去重会重复打扰值班同学
- **自问**（文档原题）：WS 客户端离线，告警会丢吗？怎么改成可靠投递？

**P8 通关标准**：`docker compose up` 一条命令起全栈，端到端演练产出"交易上链 → Webhook 收到"的量化延迟，重启不中断监听。

---

## P9 · 生产化

### T9.1 指标与看板（M）

- **对应**：12.3、专题演练 12
- **产出**：`internal/metrics/`、`deploy/prometheus.yml`、Grafana 面板 JSON
- **要求**：四个指标 `broadcast_total`、`alert_latency_seconds`(Histogram)、`subscription_count`、`chain_height`；`prometheus.yml` 抓取 + `for: 2m` 的延迟告警规则
- **验收**：
  - `curl localhost:9090/metrics` 能看到四个指标且随负载变化
  - 人为拉高延迟 → Grafana 告警在 2 分钟后触发（不是瞬时触发）
  - **标签基数受控**：没有把地址/交易哈希做标签（`grep` 验证）
- **坑**：无限基数标签会撑爆 Prometheus；Histogram 的桶要按真实分布调；`for:` 不配会抖动报警
- **自问**（文档原题）：一个指标如果不能对应一个运维动作，还值不值得暴露？

### T9.2 性能优化与基准对比（L）

- **对应**：12.1
- **产出**：优化前后的 `benchstat` 对比报告（写进 `docs/perf.md`）
- **要求**：至少做三件事——连接池参数调优、热点缓存（内存 + Redis 双写）、日志/JSON 解析路径优化
- **验收**：
  - `benchstat before.txt after.txt` 有明确提升数据，**没有一处是靠"感觉快了"**
  - 优化前后各压一轮同样的负载，P50/P99 都记录
- **坑**：文档明确说"没有前后数据的优化等于没优化"；缓存双写要考虑失效顺序
- **自问**：为什么"少调用"通常比"单次更快"收益更大？

### T9.3 安全与合规检查清单（M）

- **对应**：12.2
- **产出**：`docs/security-checklist.md` + 代码层改造
- **要求**：
  - RPC 不暴露公网；出站 TLS；管理接口单独监听 `127.0.0.1`
  - 审计日志追加写 + 周期性哈希（可上链或异地）
  - `govulncheck ./...` 零高危；依赖 `go.sum` 校验在 CI 打开
  - 敏感配置一律环境变量/KMS，镜像内零密钥
- **验收**：
  - `govulncheck` 输出可解释（有高危必须处理，无高危记录版本）
  - `docker history` / 解包镜像 `grep` 不到任何 key/密码/助记词
  - 审计日志能回答"哪把密钥、什么时间、被谁用在哪笔数据上"
- **坑**：把审计写成"普通日志"就失去了防篡改意义；合规检查要进 CI，不能靠人记
- **自问**：为什么"审计日志不可篡改"在金融系统里是刚需，而不是加分项？

### T9.4 CI/CD 与发布预案（L）

- **对应**：12.4
- **产出**：`.github/workflows/ci.yml`（或等价）、多阶段 `Dockerfile`、`docs/runbook.md`
- **要求**：
  - CI：`go vet` + `go test -race` + `golangci-lint` + `govulncheck` + 镜像扫描
  - 多阶段构建，运行镜像只含二进制 + ca-certificates
  - Runbook 写明：灰度策略、回滚步骤、每条告警对应的处置动作
- **验收**：
  - CI 在 PR 上真实跑绿（截图或链接）
  - 镜像体积 < 30MB（多阶段生效的证据）
  - Runbook 里"回滚"能被执行（不是"视情况处理"）
- **坑**：密钥进镜像 = 一旦推公共仓库即泄露；回滚路径没想清楚的发布等于裸奔
- **自问**：灰度验证的是测试网验证不到的哪些东西？

**P9 通关标准**：一条命令部署、一个面板看全貌、一份 Runbook 能让别人接手值班。

---

## 4. 我如何校验你的代码（校验协议）

每次你说"T x.y 做完了"，我会按这个顺序看：

1. **结构**：文件是否在约定位置、包边界是否干净（比如 `internal/chain` 有没有偷 import `go-ethereum`）
2. **可运行**：跑你写的验收命令（`go test`、`curl`、`docker compose ps`），**只看真实输出，不看你的描述**
3. **边界**：专挑畸型输入、并发、崩溃恢复这三类（这是教程反复强调的地方）
4. **语义**：关键概念有没有搞反——Keccak vs SHA3、topic 对齐、`pending` vs `latest`、游标与数据的事务关系
5. **测试质量**：是"覆盖了行为"，还是"为了让覆盖率好看"

**输出格式**：`通过 / 有条件通过（列出必须修的 N 条）/ 不通过（指出最小复现路径）`，附：

- 具体文件:行号
- **为什么**这是问题（对应文档哪一节）
- 修的方向（一句话），**不给完整补丁**
- 你需要自己回答的一个追问

**我不会做的事**：不直接改你的文件、不把整段实现贴给你。你说"给我看一版参考实现"，我才会给——但那时这个任务的学习价值就归零了，你自己权衡。

---

## 5. 进度追踪

复制这段到你的提交信息或 issue 里，做完一个勾一个：

```
P0 [ ]T0.1 [ ]T0.2 [ ]T0.3 [ ]T0.4
P1 [ ]T1.1 [ ]T1.2 [ ]T1.3 [ ]T1.4
P2 [ ]T2.1 [ ]T2.2 [ ]T2.3
P3 [ ]T3.1 [ ]T3.2 [ ]T3.3
P4 [ ]T4.1 [ ]T4.2 [ ]T4.3
P5 [ ]T5.1 [ ]T5.2 [ ]T5.3 [ ]T5.4
P6 [ ]T6.1 [ ]T6.2 [ ]T6.3 [ ]T6.4
P7 [ ]T7.1 [ ]T7.2 [ ]T7.3
P8 [ ]T8.1 [ ]T8.2 [ ]T8.3 [ ]T8.4
P9 [x]T9.1 [x]T9.2 [x]T9.3 [x]T9.4
```

**提交信息约定**（方便我 diff 校验）：

```
feat(T4.1): 单合约 Transfer 订阅与阈值过滤

- 订阅断线自动重连，退避 1s/2s/4s
- IsLargeTransfer 表驱动测试 3 用例
- 验收：go test -race ./internal/monitor/ 通过
```

---

## 6. 关键坑位速查（全教程风险提示汇总）

**密码学**

- Keccak-256 ≠ SHA3-256，混用地址全错
- `crypto.Sign` 只吃 32 字节哈希；V 是 0/1 不是 27/28
- 以太坊地址无内置校验位，EIP-55 只是大小写约定；转错一位 = 永久丢失

**链数据**

- topic 是 32 字节，地址取末 20（`[12:]`）
- 金额是最小单位整数，忘除精度是最高发错误
- 同一收据里混着多种事件，按 topic0 过滤，不按下标

**并发**

- 不 close 订阅者 channel（panic 源）
- map 零值不能写
- `time.Sleep` 不理会 ctx，取消信号传不下去

**交易**

- `SendTransaction` ≠ 上链
- `already known` 不是失败，别盲目重试
- `pending` 与 `latest` nonce 语义不同
- 同 nonce 才能 RBF 替换

**索引**

- 游标推进与落库必须同事务
- 只认"最新块"会误判到账，必须有确认缓冲
- 重组回滚要有深度上限

**工程**

- `.env` 在第一次提交前就 ignore
- 密钥不进镜像，日志不打私钥
- 优化必须有前后数据

---

## 7. 关于范围的三个假设（不成立请直接说）

1. **按文档 12 章全覆盖**，包含第 10 章的出金/签名链路（不只是"只读监控"）。如果你只想做监控侧，P5、P7 可以降级为"理解 + 最小实现"。
2. **开发链先本地 geth dev**，Sepolia 只在 T5.2/T8.4 验证真实网络行为时用。理由：免费、可重置、迭代快。
3. **数据库用 pgx/v5**（不用 `database/sql`）。如果你要练 `database/sql` 的标准用法，告诉我，我把 P6 的验收命令相应调整。

---

_本蓝图对应教程 12 章 + 12 个专题演练，任务编号可回溯到具体章节。修订时请说明改了哪个任务。_
