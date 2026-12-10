# 安全与合规检查清单（T9.3）

> 每一行都要能回答「怎么验证」，否则它只是愿望而不是检查。
> 本清单随代码演进；每条都写了当前的验证方式与结论。
>
> 最近核查：2026-12-10。`govulncheck ./...` 在 `go1.27.4` 下 **0 漏洞**。

---

## 1. 网络暴露面

| 检查项 | 做法 | 验证 | 结论 |
| --- | --- | --- | --- |
| RPC 不暴露公网 | 节点端口只绑 `127.0.0.1` | `deploy/docker-compose.yml` 里 `127.0.0.1:${GETH_HTTP_PORT}:8545` | ✅ |
| 数据库/Redis 不出本机 | 同上，只绑回环 | compose 的 `127.0.0.1:${POSTGRES_PORT}:5432` / `REDIS_PORT` | ✅ |
| 查询 API 只监听本机 | `API_ADDR=127.0.0.1:8080` | `.env.example` 默认值 | ✅ |
| 指标/管理接口单独监听回环 | `METRICS_ADDR=127.0.0.1:9090`，默认关闭 | `cmd/indexer/main.go` 只在该变量非空时启动 | ✅ |
| 出站走 TLS | RPC/Webhook 用 `https://` | 配置项；本地 geth 用 http 是有意的例外 | ⚠️ 生产必须 |

> ⚠️ 本地 dev 链走明文 http 是刻意的：它只在回环地址上。生产 RPC 必须是 https，
> 这条写在部署清单里，而不是代码里强制（否则本地开发无法运行）。

## 2. 密钥与镜像

| 检查项 | 做法 | 验证 | 结论 |
| --- | --- | --- | --- |
| 敏感配置只走环境变量/KMS | `WALLET_MASTER_KEYS`、`PRIVATE_KEY`、`POSTGRES_PASSWORD` 全部来自 env | `.env.example` 只有占位值 | ✅ |
| `.env` 不入库 | `.gitignore` 忽略 `.env` 与 `.env.*`（保留 `.env.example`） | `git check-ignore -v .env` 有输出 | ✅ |
| 镜像内零密钥 | 多阶段构建，运行镜像只含二进制 + ca-certificates | `docker history` / 解包后 `grep -rE 'PRIVATE_KEY\|mnemonic\|BEGIN.*KEY'` 无结果 | ✅ |
| 主密钥来自 KMS | `MasterKeyProvider` 接口，`EnvKeyProvider` 只是本地实现 | `internal/wallet/envelope.go` | ✅（接口已就位） |

## 3. 密钥材料在进程内

| 检查项 | 做法 | 验证 | 结论 |
| --- | --- | --- | --- |
| 私钥不落日志 | 日志只打地址、keyID、长度 | 全仓库 `grep` 无 `Info/Warn/Error(..., priv/key/mnemonic)` | ✅ |
| 信封不打印密文 | `Envelope.String()` 只输出版本号与长度 | `internal/wallet/envelope.go` 的 `String` | ✅ |
| 解密后尽力清零 | `wipe([]byte)`、`zeroECDSAKey` | `withdraw.go` 的 `defer zeroECDSAKey`、`hd.go` 的 `wipe` | ✅ |
| 日志兜底防泄漏 | `logx.Sensitive(v)` 永远输出 `[REDACTED]` | `internal/logx/logx.go` | ✅ |

> 「尽力清零」是 Go 能给出的最强保证，不是密码学保证：GC 可能保留副本。
> 真正的边界是 HSM/KMS（见 `docs` 里 T7.2 的自问）。

## 4. 依赖与供应链

| 检查项 | 做法 | 验证 | 结论 |
| --- | --- | --- | --- |
| `go.sum` 校验进 CI | `go mod verify` + CI 步骤 | `.github/workflows/ci.yml` | ✅ |
| 无已知漏洞 | `govulncheck ./...` | `go1.27.4` 下 `0 vulnerabilities` | ✅ |
| 标准库版本受控 | `go.mod` 的 `toolchain go1.27.4` | 低于此版本的标准库有已知 CVE | ✅ |
| 第三方依赖最小 | `gorilla/websocket v1.5.1`、`x/net v0.60.0`、`otel v1.47.0` 均已升到修复版 | `go.mod` | ✅ |

> 为什么把 toolchain 写进 `go.mod`：漏洞出在标准库时，唯一修法是换 Go 版本。
> 写进去之后，任何机器（包括 CI）构建时都会自动用上修复版，而不是靠人记得升级。

## 5. 审计日志（防篡改）

| 检查项 | 做法 | 验证 | 结论 |
| --- | --- | --- | --- |
| 追加写 | `O_APPEND`，每次写后 `fsync` | `internal/audit/chainlog.go` 的 `Append` | ✅ |
| 哈希链 | `hash[n] = SHA256(prev_hash ‖ canonical(entry))` | `ComputeHash` | ✅ |
| 可发现篡改/删除/重排 | `VerifyFile` 校验序号、前驱哈希、自身哈希 | `chainlog_test.go` 的 tamper/deletion 用例 | ✅ |
| 拒绝续写断链 | `Open` 先验证再追加 | `TestOpenRefusesTampered` | ✅ |
| 周期性锚定到外部 | `LastHash()` 交给上链/异地存储 | 接口已提供；外部锚定属于部署 | ⚠️ 部署侧 |

### 它能回答的问题

> 「哪把密钥、什么时间、被谁用在哪笔数据上？」

一条记录形如：

```json
{"seq":1,"at":"2026-12-10T15:04:05.123Z","actor":"signer","action":"withdraw.sign","key_id":"v1","subject":"0xabc…","outcome":"allow","detail":"req-42","prev_hash":"genesis","hash":"…"}
```

> ⚠️ 锚定：只存本地时，能改日志的人可以重算整条链。把 `LastHash()` 定期写到
> 外部（链上交易、异地只写存储）之后，重写历史就必须同时改外部锚点。

## 6. 为什么「审计不可篡改」在金融系统是刚需

普通日志是「排查问题」用的：可丢、可采样、可删。审计日志回答的是
事后问题（纠纷、监管、内审），一旦可以改，「有过这件事」和「没发生过」
就无法区分。哈希链把「可信」从「相信运维不会改」变成「改了一定会被发现」。

## 7. 待办（需要部署侧完成）

- [ ] 生产 RPC / Webhook 全部 https，并在网关层限制入站。
- [ ] `WALLET_MASTER_KEYS` 改为 KMS（`MasterKeyProvider` 已有接口）。
- [ ] 审计日志的 `LastHash()` 周期性锚定到外部。
- [ ] `docker scout cves` / `trivy` 扫镜像（CI 里已接入 `trivy`）。
