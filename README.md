# ChainVault

> 链上资产监控与告警后端 —— 多链接入 → 索引 → 钱包签名 → 风控 → 告警分发 → 生产可观测。

当前进度：**P0 工程基线 + P1 密码学与链数据模型** 已完成，
任务清单与验收标准见 [`docs/ChainVault-0到1任务蓝图.md`](docs/ChainVault-0到1任务蓝图.md)。

---

## 环境要求

| 依赖 | 版本 | 说明 |
| ---- | ---- | ---- |
| Go | 1.27.x | `go.mod` 已锁定 `go 1.27.1` |
| Docker | 29.x | 只用于起本地依赖（postgres / redis / geth） |
| golangci-lint | 2.x | 可选，`make lint` 未安装时自动跳过 |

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

```
ChainVault/
├── cmd/monitor/       # 主服务入口：订阅 + 告警
├── internal/
│   ├── config/        # 配置加载与启动前校验
│   ├── logx/          # slog 封装（traceID 贯穿全链路）
│   ├── evm/           # 地址派生 / 签名 / ERC-20 解码等纯函数
│   └── blockchain/    # 教学用最简 PoW 链（不进主链路，可整体删除）
├── tools/addr/        # 地址 EIP-55 校验和转换小工具
├── deploy/            # docker-compose 本地依赖编排
├── docs/              # 任务蓝图与设计文档
└── Makefile
```

---

## 已实现能力

### 密码学与链数据模型（`internal/evm`）

| 能力 | 说明 |
| ---- | ---- |
| 地址派生 | 私钥 → 公钥 → `Keccak256(pubkey[1:])` 末 20 字节 → 地址 |
| EIP-55 校验和 | 自己实现大小写混排算法，**不**依赖 `common.Address.Hex()` |
| 签名与公钥恢复 | 消息哈希 → `crypto.Sign` → `SigToPub` → 比地址，含"改一个字节"反例 |
| ERC-20 Transfer 解码 | 按 `Topics[0]` 过滤、严格校验 topics/data 长度、精度换算 |

**关键实现约束**（这些是静默失败的常见来源）：

- 用 **Keccak-256**（`sha3.NewLegacyKeccak256`），不是 SHA3-256 —— 两者填充字节不同，混用地址全错
- `crypto.Sign` 只接受 32 字节哈希；返回的 `V` 是 **0/1**，不是 27/28
- `Topics[1][12:]` 取末 20 字节（高 12 字节补零）
- 金额是**最小单位整数**，展示前必须除以 `10^decimals`

### 工程基线

- `internal/config`：全部配置从环境变量读，`Load()` 启动即校验，缺项时明确指出**缺哪一项**
- `internal/logx`：基于 `log/slog` 的 JSON handler，`context` 携带 `trace_id`，`Sensitive()` 兜底防密钥入日志
- `deploy/docker-compose.yml`：密码全部走环境变量插值，端口只绑定 `127.0.0.1`

---

## 常用命令

| 命令 | 作用 |
| ---- | ---- |
| `make up` / `make down` | 起停本地依赖（数据卷保留） |
| `make down-v` | 连数据卷一起删（改了 initdb 脚本后用） |
| `make test` / `make test-race` | 单元测试 / 带竞态检测 |
| `make cover` | 覆盖率报告 |
| `make lint` | `gofmt` + `go vet` + `golangci-lint` |
| `make accounts` | 打印 geth dev 账户地址并写入 `.env` |
| `make rpc` | 手动发一条 JSON-RPC 请求 |
| `make verify` | 验收检查：三服务 healthy + RPC 返回 result + DB/Redis 可连 |

---

## 进度追踪

```
P0 [x]T0.1 [x]T0.2 [x]T0.3 [x]T0.4
P1 [x]T1.1 [x]T1.2 [x]T1.3 [x]T1.4
P2 [ ]T2.1 [ ]T2.2 [ ]T2.3
P3 [ ]T3.1 [ ]T3.2 [ ]T3.3
P4 [ ]T4.1 [ ]T4.2 [ ]T4.3
P5 [ ]T5.1 [ ]T5.2 [ ]T5.3 [ ]T5.4
P6 [ ]T6.1 [ ]T6.2 [ ]T6.3 [ ]T6.4
P7 [ ]T7.1 [ ]T7.2 [ ]T7.3
P8 [ ]T8.1 [ ]T8.2 [ ]T8.3 [ ]T8.4
P9 [ ]T9.1 [ ]T9.2 [ ]T9.3 [ ]T9.4
```
