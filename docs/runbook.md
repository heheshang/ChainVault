# ChainVault 运行手册（Runbook）

> 值班的人第一次拿到这份文档时，应该能在不看代码的情况下：
> 判断「现在哪里坏了」、执行「怎么修」、或者执行「怎么退回去」。
> 每条告警都对应一个**可执行**的动作，而不是「请检查」。

---

## 0. 一页速查

| 症状 | 先做什么 | 跳转 |
| --- | --- | --- |
| 延迟告警（AlertLatencyHigh） | 看 `/metrics` 的 `alert_latency_seconds` 分位 | [§2.1](#21-alertlatencyhigh) |
| 订阅数掉 0（SubscriptionDown） | 查 RPC 连通与 WebSocket 日志 | [§2.2](#22-subscriptiondown) |
| 区块高度不涨（ChainHeightStalled） | 对比 geth 的 `eth_blockNumber` | [§2.3](#23-chainheightstalled) |
| 广播失败率高（BroadcastFailureRateHigh） | 看 nonce / gas / RPC | [§2.4](#24-broadcastfailureratehigh) |
| outbox 死信（OutboxDeadLetters） | 查 webhook 目标与重试 | [§2.5](#25-outboxdeadletters) |
| 版本有问题，需要回滚 | 直接执行 [§3](#3-回滚步骤) | [§3](#3-回滚步骤) |

必备信息：

- 指标地址：`http://127.0.0.1:9090/metrics`（`METRICS_ADDR`）
- 健康检查：`http://127.0.0.1:9090/healthz`
- 查询 API：`http://127.0.0.1:8080`
- 日志：`docker logs -f chainvault-indexer`（或 systemd `journalctl -u chainvault`）

---

## 1. 灰度策略

> 灰度验证的是**测试网验证不到**的东西：真实链上负载的分布、真实
> RPC 节点的抖动、真实 webhook 接收端的超时、以及真实数据量下的查询延迟。

### 1.0 一条命令部署

```bash
IMAGE_TAG=2026-12-10-abc1234 docker compose \
  -f deploy/docker-compose.prod.yml --env-file .env up -d
```

应用端口（API `8080`、指标 `9090`）只绑在宿主机回环地址上，对外必须经反向代理。

### 1.1 发布顺序

1. **影子流量**（可选，1 个区块确认）：新版本只读、只打日志，不写库、不广播。
2. **金丝雀 5%**：只处理 5% 的区块范围（例如每 20 个区块处理 1 个），持续 ≥ 30 分钟。
3. **25% → 100%**：每一档至少观察一个告警窗口（延迟告警 `for: 2m`，建议每档 ≥ 15 分钟）。

### 1.2 每一档的放行标准（必须全部满足）

| 指标 | 放行阈值 |
| --- | --- |
| `alert_latency_seconds` P99 | 不高于上一档的 1.2 倍 |
| `broadcast_total{outcome="failure"}` 占比 | < 1% |
| `subscription_count` | 不下降 |
| `chain_height` | 持续增长，滞后 < 10 个区块 |
| 错误日志 | 无新的 `ERROR` 模式 |

任一项不满足 → 停在当前档，按 [§3](#3-回滚步骤) 回滚。

### 1.3 灰度检查命令

```bash
# 延迟分位
curl -s 127.0.0.1:9090/metrics | grep 'alert_latency_seconds'
# 广播结果分布
curl -s 127.0.0.1:9090/metrics | grep 'broadcast_total'
# 订阅与高度
curl -s 127.0.0.1:9090/metrics | grep -E 'subscription_count|chain_height'
```

---

## 2. 告警处置

每条告警的来源见 `deploy/prometheus-rules.yml`。

### 2.1 AlertLatencyHigh

**含义**：从「链上事件出现」到「告警发出」的 P95/P99 超过阈值，持续 2 分钟。

**处置顺序**：

1. 看分位分布：`curl -s 127.0.0.1:9090/metrics | grep alert_latency_seconds`
2. 判断瓶颈在哪一段：
   - 扫描慢 → `chain_height` 滞后大 → 走 [§2.3](#23-chainheightstalled)
   - 分派慢 → outbox 积压 → 走 [§2.5](#25-outboxdeadletters)
   - 数据库慢 → `pg_stat_activity` 里找长事务：`SELECT pid, state, query FROM pg_stat_activity WHERE state <> 'idle';`
3. 若是短时尖峰（链上集中出块），等一个窗口确认是否自行恢复。
4. 持续不恢复 → 按 [§3](#3-回滚步骤) 回滚。

### 2.2 SubscriptionDown

**含义**：`subscription_count` 掉到 0（或低于预期）。

**处置顺序**：

1. 确认 RPC 可达：`curl -s -X POST -H 'Content-Type: application/json' --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' $RPC_URL`
2. 看日志中的重连与退避：`docker logs chainvault-indexer 2>&1 | grep -iE 'reconnect|subscribe|websocket'`
3. 若 RPC 正常但订阅未恢复：重启进程（订阅会重建）。
4. 若是上游节点限制连接数 → 换节点或降低并发。

### 2.3 ChainHeightStalled

**含义**：`chain_height` 在窗口内没有增长。

**处置顺序**：

1. 对比上游：`curl ... eth_blockNumber`。
   - 上游也不涨 → 链本身停了（dev 链常见），不是我们的问题。
   - 上游在涨而我们不涨 → 我们卡住。
2. 检查扫描器日志与数据库写入：`docker logs chainvault-indexer 2>&1 | tail -50`
3. 检查是否卡在某个坏区块：日志里通常有明确的区块号。
4. 数据库锁：`SELECT * FROM pg_locks WHERE NOT granted;`
5. 处理不了 → 回滚到上一版本，坏区块留待事后分析。

### 2.4 BroadcastFailureRateHigh

**含义**：`broadcast_total{outcome="failure"}` 占比过高。

**处置顺序**：

1. 看失败原因分布（日志里的错误信息）：
   - `nonce too low` / `replacement underpriced` → 有并发广播，检查 nonce 管理
   - `insufficient funds` → 热钱包余额不足，**立即充值**
   - `timeout` / 连接错误 → RPC 不稳，切换节点
2. 确认没有重复广播同一笔交易（幂等键）。
3. nonce 卡住：发一笔同 nonce 的空交易替换，或等上一笔确认。

### 2.5 OutboxDeadLetters

**含义**：outbox 里的消息重试耗尽，进入死信。

**处置顺序**：

1. 查死信原因：目标 webhook 是否 5xx / 超时 / 拒收。
2. 测试目标：`curl -v -X POST $WEBHOOK_URL -d '{"test":true}'`
3. 目标恢复后，把死信重新入队（或按业务决定丢弃并记录）。
4. 若是我们自己的 bug（例如序列化错误）→ 回滚。

---

## 3. 回滚步骤

> 回滚不是「视情况处理」。下面是**可直接执行**的命令。

### 3.1 前提

- 每次发布都打了镜像 tag，例如 `chainvault:2026-12-10-abc1234`。
- 数据库迁移**必须向后兼容**（只加列/表，不删不改），否则回滚会失败。
  不兼容的迁移要拆成两次发布：先加新结构，再删旧的。

### 3.2 用 Docker Compose 回滚

```bash
# 1) 找到上一个好的 tag
docker images chainvault --format '{{.Tag}}\t{{.CreatedAt}}' | head

# 2) 改 compose 里的 image tag(或用环境变量), 只重建应用容器
IMAGE_TAG=2026-12-09-def5678 docker compose \
  -f deploy/docker-compose.prod.yml --env-file .env up -d indexer

# 3) 确认健康
curl -sf 127.0.0.1:9090/healthz && echo OK
curl -s 127.0.0.1:9090/metrics | grep -E 'chain_height|subscription_count'
```

### 3.3 数据库迁移回滚（仅在必要时）

```bash
make migrate-down   # 回滚最近一次迁移
```

> ⚠️ 只有在确认该迁移**没有破坏性**（例如只是加索引）时才回滚。
> 涉及数据删除的迁移，回滚前必须先备份：
> `pg_dump $DATABASE_URL > backup-$(date +%s).sql`

### 3.4 回滚后的验证清单

- [ ] `/healthz` 返回 200
- [ ] `chain_height` 恢复增长
- [ ] `subscription_count` 回到正常值
- [ ] `broadcast_total{outcome="failure"}` 占比回落
- [ ] 日志无新的 panic

---

## 4. 日常维护

| 频率 | 动作 |
| --- | --- |
| 每天 | 看 Grafana 总览面板；检查磁盘（日志与 DB） |
| 每周 | `govulncheck ./...`；`docker scout cves` 或 `trivy image` |
| 每月 | 验证一次审计日志链：`VerifyFile`（见 `internal/audit`） |
| 每次发布 | 灰度检查表 + 回滚 tag 已确认存在 |
