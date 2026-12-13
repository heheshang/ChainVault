# ChainVault

> 链上资产监控与告警后端：多链资产接入 → 实时监控 → 区块索引 → 出金签名 → 风控闸门 → 告警分发 → 生产可观测。
>
> 三个长驻进程、一份 PostgreSQL、一套迁移。每个进程职责单一、边界由窄接口隔开，
> 组合起来才是一条完整链路，而不是几个各自为战的模块。

---

## 1. 系统全貌

### 1.1 进程与依赖

```mermaid
flowchart LR
    subgraph chain["以太坊节点"]
        WS["WebSocket endpoint<br/>eth_subscribe（有新日志才推送）"]
        HTTP["HTTP endpoint<br/>eth_getLogs / eth_call / eth_blockNumber"]
    end

    subgraph procs["ChainVault 进程（各自独立部署）"]
        direction TB
        MON["monitor<br/>实时监控 + 告警生命周期"]
        IDX["indexer<br/>区块索引 + 查询 API"]
        WAL["walletd<br/>出金签名 + 风控闸门<br/>替换交易 + 复核"]
    end

    subgraph data["存储"]
        PG[("PostgreSQL 17<br/>transfers / alerts / outbox / risk_events")]
        RD[("Redis 7<br/>令牌桶 / 日累计 / 查询缓存")]
    end

    subgraph out["对外"]
        WH["Webhook"]
        MAIL["SMTP"]
        PROM["Prometheus"]
        CLIENT["查询客户端 / 面板"]
    end

    MON -- "① 订阅 Transfer 日志" --> WS
    MON -- "② 读区块头 / 确认数" --> HTTP
    MON -- "③ 写 alerts · alert_events · outbox" --> PG
    MON -- "④ 投递告警" --> WH
    MON --> MAIL

    IDX -- "① 区间日志 + 区块头" --> HTTP
    IDX -- "② 写 blocks · transfers · 游标（同事务）" --> PG
    IDX -- "③ 查询缓存 / 分片" --> RD
    IDX -- "④ 只读查询 API" --> CLIENT

    WAL -- "① nonce / gas / 广播 / 替换" --> HTTP
    WAL -- "② 写 risk_events · outbox · nonces<br/>读待复核事件" --> PG
    WAL -- "③ 频控令牌桶 / 日累计" --> RD

    PROM -. "抓取 /metrics（三个进程各一个端口）" .-> MON
    PROM -. "抓取 /metrics" .-> IDX
    PROM -. "抓取 /metrics" .-> WAL

    classDef node fill:#eef2ff,stroke:#4f46e5,stroke-width:1.5px,color:#1e1b4b
    classDef proc fill:#e8f5ee,stroke:#2da44e,stroke-width:2px,color:#0b3d20
    classDef db fill:#fff4e5,stroke:#d97706,stroke-width:2px,color:#5c3a00
    classDef ext fill:#fdecec,stroke:#dc2626,stroke-width:1.5px,color:#5c1010
    class WS,HTTP node
    class MON,IDX,WAL proc
    class PG,RD db
    class WH,MAIL,PROM,CLIENT ext
```

图中的形状沿用 ProcessOn / draw.io 的习惯：**圆角矩形是服务，圆柱是数据库，箭头上的编号是调用顺序**。
颜色区分角色：紫色是以太坊节点，绿色是 ChainVault 进程，橙色是存储，红色是外部系统。

图中三条主要的读写路径（按进程编号）：

1. **monitor**：① 经 WebSocket 订阅 Transfer 日志 → ② 用 HTTP 读区块头判断确认数/重组 →
   ③ 在同一事务里写告警状态、事件和待发消息 → ④ 由 outbox 派发器投递到 Webhook / SMTP。
2. **indexer**：① 用 `eth_getLogs` 拉区间日志、批量拉区块头 →
   ② 一个批次一个事务写入 `blocks` / `transfers` 并推进游标 → ③ 可选的两级查询缓存 →
   ④ 通过同进程的只读 API 对外提供查询。
3. **walletd**：① 读 nonce、估 gas、广播已签名交易（卡单时用同 nonce 的更高 gas 交易替换）→
   ② 留痕 `risk_events`、写 outbox、保存已用 nonce，并提供待复核事件的查询与回写 →
   ③ 用 Redis 做频控与日累计（未配置 Redis 时退回进程内实现）。

三个进程的隔离不是「为了微服务而微服务」，而是安全边界：

| 进程      | 读链 | 写库                                       | 持私钥 | 存在的理由                                                       |
| --------- | ---- | ------------------------------------------ | ------ | ---------------------------------------------------------------- |
| `monitor` | ✅   | `alerts` / `outbox`                        | ❌     | 低延迟发现大额转账；告警状态与确认数推进                         |
| `indexer` | ✅   | `blocks` / `transfers`                     | ❌     | 完整历史可查询；API 与索引同进程，读到的永远是「自己写出来的库」 |
| `walletd` | ✅   | `risk_events` / `outbox` / `wallet_nonces` | ✅     | 唯一接触密钥的代码路径；进程边界是最便宜的私钥隔离               |

> **为什么出金不能和索引器同进程**：索引器里任何一个 RPC 解析漏洞都会变成私钥暴露面。
> 进程边界 + 最小权限用户（distroless nonroot）是这个项目最划算的一层防御。

### 1.2 一次大额转账的完整链路

```mermaid
sequenceDiagram
    autonumber
    participant N as 节点
    participant M as monitor
    participant PG as PostgreSQL
    participant D as Outbox 派发器
    participant H as Webhook / 日志

    N-->>M: ① eth_subscribe 推送 Transfer 日志
    M->>M: ② 阈值判定（小额在这里就丢弃，不落库）
    M->>PG: ③ INSERT alerts(DETECTED) + alert_events
    M->>PG: ④ UPDATE alerts(CONFIRMING) + outbox（同一事务）

    loop ⑤ 每 15s 对账（Reconciler）
        M->>N: eth_blockNumber（当前链头）
        M->>N: eth_getBlockByNumber(block_number)
        alt 该高度哈希变了 → 重组
            M->>PG: REORGED + retract 事件 + outbox（同一事务）
        else 确认数 ≥ N
            M->>PG: CONFIRMED + outbox
        end
        alt 确认数 ≥ finality
            M->>PG: FINALIZED + outbox
        end
    end

    D->>PG: ⑥ SELECT ... FOR UPDATE SKIP LOCKED（抢占租约）
    D->>H: ⑦ POST 告警（带 Idempotency-Key）
    D->>PG: ⑧ UPDATE outbox SET status='sent'
```

逐步说明：

| 步骤 | 谁做的         | 做了什么                                        | 为什么在这个位置                               |
| ---- | -------------- | ----------------------------------------------- | ---------------------------------------------- |
| ①    | 节点 → monitor | 推送命中的 Transfer 日志                        | 订阅延迟最低，但断线期间会丢，所以还有补扫     |
| ②    | monitor        | 按目标阈值过滤                                  | 早丢弃：小额转账不占数据库与后续状态机开销     |
| ③    | monitor        | 落库告警与首条事件                              | `dedup_key` 唯一，重复投递天然幂等             |
| ④    | monitor        | 推进到 `CONFIRMING` 并入队 outbox               | 与 ③ 同类，状态与消息不分离                    |
| ⑤    | monitor        | 轮询链头，推进 `CONFIRMED` / `FINALIZED` 或撤回 | 订阅只在有新日志时推送，「又过了一个块」靠轮询 |
| ⑥    | 派发器         | 用 `SKIP LOCKED` 认领一批消息                   | 多 worker 不互相排队；租约兜住 worker 崩溃     |
| ⑦    | 派发器         | 投递到各通道                                    | 同一幂等键，接收方可去重                       |
| ⑧    | 派发器         | 标记已发                                        | 失败则按指数退避重排，超过上限进死信           |

关键点在**同一事务**：`alerts.state`、`alert_events`、`outbox` 三张表的写入要么全提交、要么全回滚。
所以不存在「状态推进了但告警没发」或「告警发了但状态没动」这两种中间态。

### 1.3 分层与依赖方向

```mermaid
flowchart TD
    subgraph cmd["cmd（装配 layer）"]
        C1["cmd/monitor"]
        C2["cmd/indexer"]
        C3["cmd/walletd"]
    end
    subgraph domain["internal（领域 layer）"]
        MO["monitor"]
        IX["indexer"]
        AL["alert"]
        WA["wallet"]
        RI["risk"]
        AU["audit"]
    end
    subgraph infra["internal（基础设施 layer）"]
        RPC["rpc"]
        ETH["chain/eth"]
        ST["store"]
        CFG["config"]
        HS["httpserver"]
        MX["metrics"]
        LX["logx"]
        AE["apperr"]
    end
    subgraph pure["internal（纯类型 layer，零 SDK 依赖）"]
        CH["chain（类型 + 窄接口）"]
        EV["evm（地址/签名/ERC-20）"]
    end

    C1 -->|"① 装配"| MO & AL & CFG & HS & MX & ETH
    C2 -->|"① 装配"| IX & ST & CFG & HS & MX & ETH
    C3 -->|"① 装配"| WA & RI & AU & AL & CFG & HS & MX & ETH

    MO -->|"② 只用业务类型"| CH
    IX -->|"② 声明仓储接口"| CH & ST
    AL -->|"② 只用业务类型"| CH
    WA -->|"② 声明签名接口"| EV
    RI -->|"② 用错误分型"| AE
    AU -->|"② 只用业务类型"| CH

    ETH -->|"③ 实现"| CH & RPC & EV
    RPC -->|"③ 实现"| AE
    ST -->|"③ 实现"| CH

    classDef cmdLayer fill:#1f6feb,stroke:#0b3d91,color:#fff
    classDef domainLayer fill:#2da44e,stroke:#1a6b30,color:#fff
    classDef infraLayer fill:#bf8700,stroke:#7a5600,color:#fff
    classDef pureLayer fill:#8250df,stroke:#4c2889,color:#fff
    class C1,C2,C3 cmdLayer
    class MO,IX,AL,WA,RI,AU domainLayer
    class RPC,ETH,ST,CFG,HS,MX,LX,AE infraLayer
    class CH,EV pureLayer
```

图上带编号的箭头就是「流转」的方向，颜色是层：

- **① 装配（cmd → 领域 + 基础设施）**：进程入口把具体实现注入进去，是唯一的「选择者」。
- **② 声明（领域 → 纯类型，偶尔 → 基础设施）**：领域层定义自己需要的窄接口，
  只引用 `chain` 的业务类型；`risk` 只借 `apperr` 的错误分型，不碰具体存储。
- **③ 实现（基础设施 → 纯类型）**：`chain/eth`、`store` 等实现②声明的接口，
  并向下使用 `chain` 的类型与 `evm` 的编解码。

注意 ② 和 ③ 是**同一条依赖边的两端**：领域层（②）调用接口，基础设施层（③）实现它，
运行时的调用方向是「领域 → 基础设施」，而编译期的依赖方向是「基础设施 → 领域」。
这正是依赖倒置：箭头从实现指向接口，而不是反过来。

如果把层压扁成一条流转链，就是：

```mermaid
flowchart LR
    S1["① cmd<br/>选择并注入具体实现"] --> S2["② 领域层<br/>定义窄接口（ports）"]
    S2 --> S3["③ 基础设施层<br/>实现接口（adapters）"]
    S3 -. "编译期依赖（依赖倒置）" .-> S2
    S2 --> S4["④ 纯类型层<br/>业务类型 · 零 SDK"]
    S3 --> S4
    linkStyle 2 stroke:#d29922,stroke-width:2.5px
```

左图是运行时的装配顺序，虚线是编译期的反向依赖：只有「实现依赖接口」这一条，
领域层永远不 import 基础设施层。

依赖只向下：领域层不认识 pgx / go-ethereum，基础设施层实现领域层定义的接口。
`internal/chain` 与 `internal/evm` 连 SDK 都不认识 —— 所以换链、换数据库、换节点供应商时，
改动被限制在基础设施层。

读图方式：

1. **最上层 `cmd` 是装配层**：它只负责「把谁接给谁」，不含业务判断，
   三个入口分别对应三个进程（monitor / indexer / walletd）。
2. **中间 `internal` 领域层**：monitor、indexer、alert、wallet、risk、audit
   各自定义自己需要的窄接口，彼此之间只通过 `chain` 的业务类型通信。
3. **基础设施层**（rpc、chain/eth、store、config、httpserver、metrics、logx、apperr）
   实现上面这些接口，是唯一允许 import pgx / go-ethereum 的地方。
4. **最底层是纯类型**：`chain` 放业务类型与窄接口，`evm` 放地址/签名/ERC-20 编解码，
   零 SDK 依赖，因此可以被任何一层安全引用。

判断一次改动是否「放对了层」：如果新增的 import 出现在领域层且指向基础设施层，就是依赖倒置被破坏了。

---

## 2. 核心设计

### 2.1 索引器：批次即事务

```mermaid
flowchart TD
    A["LoadCursor（唯一权威起点）"] --> B["已追平链头?"]
    B -- 是 --> S["sleep(PollInterval)"] --> B
    B -- 否 --> C["重组检测：比对游标块哈希"]
    C -- "哈希不一致" --> R["RollbackTo(forkPoint)<br/>删数据 + 退游标（一个事务）"]
    R --> C
    C -- "一致" --> D["fetch：批量区块头 + 并发拉日志<br/>（全部在事务之外）"]
    D -- "可重试错误" --> E["退避重试"] --> A
    D -- "不可重试错误" --> X["退出进程（换归档节点 / 人工介入）"]
    D -- "成功" --> F["ApplyBatch：<br/>写 blocks + transfers + 推进双游标<br/>（一个事务）"]
    F --> G["next = end + 1"] --> B
```

按步骤读这张图：

1. **LoadCursor**：每次都从数据库重新读游标，不信任内存里的副本（数据库是唯一权威）。
2. **是否追平**：`scanned_block + 1 > 链头` 时无事可做，等一个轮询间隔再看。
3. **重组检测**：拿库里最高块的哈希与节点同高度的哈希比较；
   不一致就逐高度回溯到第一个一致的高度，`RollbackTo` 在**一个事务**里删掉其上的数据并把游标退回去。
4. **fetch**：批量读区块头、并发读区间日志。这一步**在事务之外**，
   因为把网络往返放进事务等于让一条连接被占住一个 RTT 的时间。
5. **错误分流**：可重试错误退避后回到第 1 步（事务已回滚，游标没动，重试安全）；
   不可重试错误（历史状态被裁剪、链不连续、重组过深）直接退出，交给人工。
6. **ApplyBatch**：写区块、转账并推进双游标，全部在**一个事务**里。
7. **next = end + 1**：只有提交成功才推进，所以任何失败都等价于「这一批没发生过」。

**为什么正确性只靠这一条结构性质**：循环里没有任何地方单独写游标，游标只在 `ApplyBatch` 内部与数据同事务推进。
三种崩溃时刻结论都是「不丢不重」：

| 崩溃时刻    | 数据库状态         | 重启后行为     |
| ----------- | ------------------ | -------------- |
| fetch 阶段  | 什么都没提交       | 从同一游标重扫 |
| 事务中途    | PG 回滚            | 从同一游标重扫 |
| COMMIT 之后 | 数据与游标都已落盘 | 从下一批继续   |

**双游标的分工**（`scanned_block` / `confirmed_block`）：

| 游标              | 语义           | 使用者                     |
| ----------------- | -------------- | -------------------------- |
| `scanned_block`   | 已入库的最高块 | 报表、对账、数据完整性     |
| `confirmed_block` | 已确认的最高块 | 告警、对外承诺、「已到账」 |

报表看扫描位：报表的价值是完整，孤块上的数据会在下一份报表里自然修正，报表是快照不是承诺。
告警看确认位：告警是对外承诺，基于孤块的告警 100% 是误报，而撤回一条已经引发行动的告警代价极大。

### 2.1.1 indexer 的运行状态图

单个 `ScanBatch` 的状态迁移（外层 `scanLoop` 在它们之间循环）：

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Startup: 进程启动
    Startup --> SelfCheck: validate()（依赖非 nil）
    SelfCheck --> Fatal: 游标指向的块不存在（ErrCursorWithoutData）
    SelfCheck --> ReorgCheck: 游标与数据互相印证（或空库）
    ReorgCheck --> ReorgCheck: 快速路径：最高块哈希一致
    ReorgCheck --> Rollback: 分叉点 F 找到且深度 ≤ 上限
    ReorgCheck --> Fatal: 深度 > 上限（ErrReorgTooDeep，需人工）
    Rollback --> Fetch: RollbackTo 单事务删数据并退游标
    ReorgCheck --> Fetch: 无重组
    Fetch: 拉区块头 + 区段日志（事务之外，并发 chunk）
    Fetch --> Check: 批次内父哈希连续性校验
    Check --> Fatal: 链不连续 / 日志块不在集合内
    Check --> Commit: 数据自洽
    Commit: ApplyBatch：写 blocks/transfers 并推进游标（单事务）
    Commit --> Fetch: 提交成功，继续下一批
    Commit --> Retry: 提交失败（事务已回滚，游标没动）
    Fetch --> Retry: 节点/DB 抖动（可重试）
    Retry --> Fetch: 退避 RetryInterval 后重扫同一游标
    Retry --> Fatal: 不可重试（配置 / 归档节点 / 深重组）
    Check --> CaughtUp: from > head
    CaughtUp --> ReorgCheck: 轮询 PollInterval 后再看
    Fatal --> [*]: 进程退出（日志指明原因）
    CaughtUp --> [*]: ctx 取消（SIGINT/SIGTERM 优雅退出）
```

| 状态        | 含义                                                     | 代码位置                        |
| ----------- | -------------------------------------------------------- | ------------------------------- |
| `SelfCheck` | 启动时只查一次：游标说扫到 N，库里必须有第 N 块           | `Scanner.checkCursor`           |
| `ReorgCheck`| 每批前比对游标所指块的哈希，不一致就回溯找分叉点          | `Scanner.scanForReorg`          |
| `Rollback`  | 单事务删除分叉点之上的数据并把两个游标退回去              | `CursorStore.RollbackTo`        |
| `Fetch`     | 区块头与日志并发拉取，只读、无副作用                      | `Scanner.fetch`                 |
| `Commit`    | 数据与游标同一事务：没有中间态，失败即什么都没发生        | `CursorStore.ApplyBatch`        |
| `Retry`     | 可重试错误退避后重来；重试不需要补偿逻辑                 | `cmd/indexer.scanLoop`          |
| `CaughtUp`  | 已追平链头，等待下一轮轮询                               | `scanLoop`                      |
| `Fatal`     | 不可重试错误：继续重试只会刷日志，不会解决问题           | `scanLoop` 返回非 nil           |

两条刻意的设计：**回滚有深度上限**（超过就退出而不是删数据，避免把「连错链」变成不可恢复的损失）；
**重试是幂等的**（失败批次在库里什么都没留下，自然从同一游标重来）。

### 2.2 告警状态机

```mermaid
stateDiagram-v2
    [*] --> DETECTED: 订阅/补扫发现转账
    DETECTED --> CONFIRMING: 登记成功
    DETECTED --> REORGED: 立即发现孤块
    CONFIRMING --> CONFIRMED: 确认数 ≥ N
    CONFIRMING --> EXPIRED: 确认窗口超时
    CONFIRMING --> REORGED: 块哈希改变
    CONFIRMED --> FINALIZED: 确认数 ≥ finality
    CONFIRMED --> REORGED: 块哈希改变
    EXPIRED --> CONFIRMED: 对账后补确认
    EXPIRED --> REORGED: 对账后撤回
    FINALIZED --> [*]
    REORGED --> [*]
```

图中每条边都是一个合法迁移，边上写的是触发条件：

| 迁移                            | 触发者                    | 含义                                |
| ------------------------------- | ------------------------- | ----------------------------------- |
| `[*] → DETECTED`                | 订阅或补扫                | 发现一笔命中目标的转账              |
| `DETECTED → CONFIRMING`         | 登记成功                  | 开始计确认数                        |
| `DETECTED → REORGED`            | 对账                      | 还没确认就发现所在块已不在主链      |
| `CONFIRMING → CONFIRMED`        | 对账（确认数 ≥ N）        | 可以对外发告警                      |
| `CONFIRMING → EXPIRED`          | 确认窗口定时器            | 迟迟等不到确认，交回对账            |
| `CONFIRMING → REORGED`          | 对账（块哈希改变）        | 撤回                                |
| `CONFIRMED → FINALIZED`         | 对账（确认数 ≥ finality） | 不可能再撤回，可以归档              |
| `CONFIRMED → REORGED`           | 对账（块哈希改变）        | 撤回已发出的告警（带 retract 事件） |
| `EXPIRED → CONFIRMED / REORGED` | 对账                      | 补确认或撤回，不会有第三条路        |

迁移表是白名单（`CanTransition`）：不在表里的组合一律拒绝。终态（`FINALIZED` / `REORGED`）不复活 ——
同一笔转账的重组后重新出现，是新的一笔，走新的 dedup_key。

**重组判据为什么必须比哈希**：只比高度会把「同高度、不同内容」的重组完全漏掉，
孤块上的告警会被永远确认为有效。哈希是身份，高度只是位置。

### 2.2.1 monitor 的运行状态图

告警状态机（2.2）描述的是「一条告警走到哪一步」，这里描述的是「monitor 这个进程里的每个目标 worker 此刻在干什么」。
两者是不同层级：worker 负责把链上事件送进状态机，状态机决定要不要发告警。

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Starting: 启动 / Reload 新增目标
    Starting --> Validating
    Validating --> Rejected: 目标配置非法 / 监听列表为空
    Rejected --> [*]: 进程拒绝启动

    Validating --> Subscribed: SubscribeTransfers 成功
    Validating --> Backoff: 订阅失败

    Subscribed --> Forwarding: 事件到达
    Forwarding --> Subscribed: 还有事件
    Forwarding --> CatchUp: 上游 channel 关闭 / 断流 / ctx 未取消
    Subscribed --> CatchUp: 订阅报错

    CatchUp --> Backoff: 补扫 [lastBlock+1, head] 完成（失败只记日志）
    Backoff --> Subscribed: 退避结束（base × 2^n，封顶 MaxBackoff）
    Backoff --> GaveUp: 连续失败达到 MaxRetries
    GaveUp --> [*]: 本目标退出，其余目标不受影响

    Subscribed --> Stopped: ctx 取消 / Reload 删除或改参数
    Forwarding --> Stopped: ctx 取消
    Backoff --> Stopped: ctx 取消
    Stopped --> [*]
```

| 状态         | 含义                                             | 代码位置                |
| ------------ | ------------------------------------------------ | ----------------------- |
| `Validating` | `Validate` 检查目标名称与阈值                    | `Watcher.Run`           |
| `Subscribed` | 每个目标一个 worker，持有独立订阅                | `runTarget`             |
| `Forwarding` | 把订阅 channel 里的事件转发到统一出口            | `forward`               |
| `CatchUp`    | 断线后先补扫区间，再重订阅                       | `WatcherConfig.CatchUp` |
| `Backoff`    | 指数退避，避免打爆节点                           | `backoff`               |
| `GaveUp`     | 达到 `MaxRetries` 后放弃；`ActiveTargets()` 可见 | `runTarget`             |
| `Stopped`    | ctx 取消或被 Reload 删除                         | `targetWorker.cancel`   |

三条设计约束：

1. **单目标故障不外溢**：任一目标的订阅失败只在它自己的 worker 里退避重试，不影响其它目标；
   全部目标都放弃时 `ActiveTargets()` 降为 0，由指标告警，而不是让进程崩溃。
2. **先补扫再退避**：订阅只在「有新日志」时推送，断线窗口里的事件永远丢失，只有区间扫描能捞回来。
   补扫与实时流重叠的部分由去重键（`txHash:logIndex`）吸收。
3. **Reload 是增量的**：同名同参数的目标保持不动，不会因为一次配置热更新断掉正在工作的订阅。

### 2.3 出金链路：所有能拒绝的检查都在副作用之前

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant H as walletd HTTP
    participant W as wallet.Withdrawer
    participant G as 风控闸门
    participant N as 节点
    participant A as 审计日志

    C->>H: POST /withdraw {to, amount, request_id}
    H->>H: 校验（地址/金额/request_id）
    H->>N: eth_getTransactionCount(pending) → nonce
    H->>N: eth_estimateGas → gasLimit ×1.2
    H->>W: Execute(request)
    W->>W: 派生地址，核对签名器持有的地址
    W->>W: 私钥 → 信封加密（AES-256-GCM）
    W->>G: Check(account, to, amount)  ← 签名之前
    alt 拒绝
        G-->>W: deny(rule, reason)
        W-->>H: ErrRiskRejected
        H->>A: 审计（outcome=risk_rejected）
        H-->>C: 403 {error, rule}
    else 放行
        W->>W: 解密私钥 → 再核对地址 → 签名
        W->>N: eth_sendRawTransaction
        W-->>H: TxHash
        H->>A: 审计（outcome=allow, tx=…）
        H->>N: eth_getTransactionCount(pending) → 对账 nonce
        H->>H: 告警写入 outbox
        H-->>C: 200 {from, tx_hash, nonce, key_id}
    end
```

按步骤读这张图（编号与图一致）：

1. **解析校验**：地址（EIP-55）、金额（正整数且不超过 uint64）、`request_id`（审计与去重键）。任一失败 → 400，并留一条审计。
2. **取 nonce 与估 gas**：`eth_getTransactionCount(pending)` + `eth_estimateGas ×1.2`。失败 → 503，不进入签名。
3. **核对签名器地址**：派生地址必须与签名器持有的地址一致，防止拿错助记词/下标。
4. **私钥信封加密**：只在内存里短暂存在，用完即清零。
5. **风控闸门**：所有能拒绝的检查都在这里，**签名之前**。
6. **拒绝路径**：写审计（`outcome=risk_rejected` + 命中规则）→ 返回 403，**没有任何链上副作用**。
7. **放行路径**：解密私钥 → 再次核对地址 → 签名 → 广播 → 审计（`outcome=allow` + tx 哈希）→
   与链上 nonce 对账一次（不一致只记录错误并告警，不中断已成功的出金）→ 告警入 outbox → 200。

风控规则链按固定优先级执行，顺序本身就是语义：

```
deny_list  → 命中即拒（白名单也不能覆盖）
allow_list → 命中即放行（跳过限额与频控）
per_tx     → 单笔限额
daily      → 日累计限额（Redis Lua 原子累加）
rate       → 令牌桶频控
```

**为什么风控在签名之前**：签名消耗密钥材料、产生可广播的密文。被拦下的请求不应该走这么远。
顺序是「所有能拒绝的检查 → 所有会产生副作用的动作」。

**审计在三条路径上都写**：参数/风控拒绝、广播失败、成功。任何没有记录的请求都可以被追问「它去哪了」。
审计日志是哈希链（每条记录含前一条的哈希），改任何一条都会让后续全部失效。
walletd 每分钟把链尾哈希写进日志，供外部锚定（上链 / 异地存储）：
能改日志的人可以重算整条链，只有外部记录才能发现越界篡改。
运维可随时只读地验证并取链尾：

```bash
walletd audit-chain audit/chainvault.audit.log   # 先验证哈希链，再输出链尾哈希
```

### 2.3.1 卡单处理：加速 / 取消

交易进池后迟迟不上链时，用同 nonce 的更高 gas 交易替换它：

```text
POST /replace  {"tx_hash": "0x…", "action": "cancel" | "speedup", "extra_tip": "…"}
```

- 先按哈希查原交易，**仍在 mempool** 才处理（已上链返回 409）。
- `cancel`：`to = self`、`value = 0`；`speedup`：保留原 to / value / data。
- 两者都至少涨价 10%（节点接受替换的下限），并核对「原交易确实由本钱包签出」，
  否则会用我们的 nonce 覆盖别人的交易。
- 结果写审计（`replace.<action>`，含新旧哈希）。

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant H as walletd HTTP
    participant N as 节点
    participant E as eth 替换逻辑
    participant A as 审计日志

    C->>H: POST /replace {tx_hash, action, extra_tip?}
    H->>H: 校验 tx_hash（32 字节 hex）与 action
    H->>N: eth_getTransactionByHash
    alt 查不到 / 已上链
        H-->>C: 404 / 409（没有可替换的交易）
    else 仍在 mempool
        H->>N: eth_getRawTransactionByHash
        H->>E: SpeedUp / Cancel（同 nonce，gas ≥ +10%）
        E->>E: 核对原交易发送方就是本钱包
        E->>N: eth_sendRawTransaction（新交易）
        H->>A: 审计（replace.<action>，旧哈希 → 新哈希）
        H-->>C: 200 {original, replacement}
    end
```

替换交易与被替换的交易共享同一个 nonce：节点只会接受其中一笔，所以结果要么是新交易上链，要么是原交易上链，不会两笔都成功。

### 2.3.2 风控事件人工复核

`risk_events` 是 append-only 的证据，复核只改复核列（`review_state` / `review_note` / `reviewed_at`）：

```text
GET  /risk/pending?limit=100
POST /risk/review  {"request_id": "…", "state": "approved" | "rejected", "note": "…"}
```

复核接口只在配置了持久化留痕时注册；终态事件再次复核返回 409，每次复核都写审计。

复核列与原始参数分开，所以复核不会改变「当时风控看到了什么」：

| 列                            | 写入方   | 可否修改             |
| ----------------------------- | -------- | -------------------- |
| 原始请求参数                  | walletd  | ❌ append-only       |
| `review_state`                | 复核接口 | ✅ 仅 `pending` 可改 |
| `review_note` / `reviewed_at` | 复核接口 | ✅ 随复核一起写      |

### 2.3.3 walletd 的运行状态图

walletd 同时是 HTTP 服务、后台任务和命令行工具，按「请求生命周期 + 进程生命周期」两块画。

**一次 `POST /withdraw` 的状态迁移**（所有能拒绝的检查都在副作用之前）：

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Decoding: 收到 POST /withdraw
    Decoding --> Rejected400: 参数非法 / 风控配置缺失
    Decoding --> Allocating: 请求合法
    Allocating: NonceManager.Allocate（互斥串行）
    Allocating --> Rejected503: 链上 nonce 读取失败
    Allocating --> Estimating: nonce = max(chainPending, localMax)+1
    Estimating --> Rejected503: gas 估算失败
    Estimating --> Executing: gasLimit 就绪（可用请求覆盖）
    Executing: Withdrawer.Execute
    Executing --> Deriving: 1. 派生地址
    Deriving --> Fatal: 助记词 / 路径错误
    Deriving --> CheckingAddress: 1.5 Signer.Address == 派生地址
    CheckingAddress --> Fatal: 密钥库配错（ErrAddressMismatch）
    CheckingAddress --> Sealing: 2. 取私钥并信封加密
    Sealing --> RiskGate: 3. 风控判定（签名之前）
    RiskGate --> Blocked: 拒绝（留痕，不签名）
    RiskGate --> Unsealing: 放行
    Unsealing --> Fatal: 解密失败 / 私钥与地址不符
    Unsealing --> Signing: 4./4.5 校验通过
    Signing --> Broadcasting: 5. SignTx
    Broadcasting --> Confirming: 6. SendTransaction（仅代表进池）
    Confirming --> Allocated: NonceManager.Confirm 对账一致
    Confirming --> Halted: nonce 不一致（停并告警）
    Allocated --> [*]: 200 + tx_hash，写审计与 outbox
    Blocked --> [*]: 4xx，写审计
    Rejected400 --> [*]
    Rejected503 --> [*]
    Fatal --> [*]: 500，写审计
    Halted --> [*]: 非重试错误，等待人工
```

**进程级状态**：

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Booting: 启动 walletd
    Booting --> Serving: 配置 / 审计日志 / 数据库 / Redis / 风控闸门装配完成
    Booting --> Exiting: 装配失败（fail closed）
    Serving --> Serving: POST /withdraw · POST /replace
    Serving --> Serving: GET /risk/pending · POST /risk/review
    Serving --> Serving: GET /healthz
    Serving --> Anchoring: 每分钟后台任务
    Anchoring --> Serving: 记录审计链 tip（LastHash）
    Serving --> Dispatching: 后台 outbox 派发器
    Dispatching --> Serving: 派发一轮完成
    Serving --> Draining: SIGINT / SIGTERM（优雅退出）
    Draining --> [*]: 在途请求完成
    Exiting --> [*]
```

| 入口 / 任务                  | 做什么                                                          | 代码位置                        |
| ---------------------------- | --------------------------------------------------------------- | ------------------------------- |
| `POST /withdraw`             | 完整出金链路（上图）                                            | `handler.withdraw`              |
| `POST /replace`              | 卡单处理：`speedup` 保 to/value/data 抬 gas；`cancel` 转给自己、value=0 | `handler.replaceTx` / `eth.SpeedUp` / `eth.Cancel` |
| `GET /risk/pending`          | 列出待复核的风控事件                                            | `handler.listPendingReviews`    |
| `POST /risk/review`          | 回写复核结论（仅 `pending` 可改，冲突返回 409）                  | `handler.reviewRiskEvent`       |
| 审计 tip 锚定（每分钟）      | 记录审计链最新哈希，便于外部锚定                                | `anchorAudit`                   |
| outbox 派发器                | 把待发告警投递到各通道                                          | `startDispatcher` / `reportOutbox` |

三类边界：**风控、地址校验、参数校验都在签名之前**；**广播成功只代表进池**，所以紧接着用 `Confirm` 对 nonce；
**审计三条路径都写**（拒绝、广播失败、成功），没有记录的请求可以被追问「它去哪了」。

### 2.4 查询 API：keyset 分页 + 两级缓存

```
GET /transfers?address=0x…&from=…&to=…&min_value=…&limit=…&cursor=…
GET /meta
GET /healthz
```

- **keyset 而不是 OFFSET**：`OFFSET 100000` 在 PG 里是「扫 10 万行再扔掉」，而 keyset 用
  `(ts, tx_hash, log_index)` 三元组游标，深翻页代价恒定。索引 `(to_addr, ts DESC, tx_hash, log_index)` 就是为它建的。
- **游标是 base64 的不透明串**：客户端只负责原样带回，解析失败返回 400 而不是空结果。
- **两级缓存**（`QUERY_CACHE_TTL>0` 时启用）：进程内 LRU + 可选 Redis，带 single-flight
  （同一 key 并发只打一次库）。Redis 连不上时退回纯内存层 —— 缓存是加速手段，不能反过来拖死查询。

---

## 3. 数据库设计

### 3.1 ER 图

```mermaid
erDiagram
    blocks {
        bigint number PK
        text hash
        text parent_hash
        timestamptz ts
    }
    transfers {
        text tx_hash PK
        int log_index PK
        bigint block_number FK
        text from_addr
        text to_addr
        text token
        numeric_78_0 value
        timestamptz ts
    }
    scan_cursor {
        text shard PK
        bigint scanned_block
        bigint confirmed_block
        timestamptz updated_at
    }
    alerts {
        bigserial id PK
        text dedup_key UK
        text address
        text tx_hash
        numeric_78_0 amount
        bigint block_number
        text block_hash
        text state
        timestamptz created_at
        timestamptz updated_at
        timestamptz state_updated_at
    }
    alert_events {
        bigserial id PK
        text dedup_key FK
        text kind
        text from_state
        text to_state
        text note
        timestamptz created_at
    }
    outbox {
        bigserial id PK
        text aggregate_id
        text idempotency_key UK
        text kind
        jsonb payload
        text status
        int attempts
        timestamptz next_attempt_at
        timestamptz locked_until
        text locked_by
        text last_error
        timestamptz sent_at
        timestamptz created_at
    }
    risk_events {
        bigserial id PK
        text request_id UK
        text account
        text to_addr
        text asset
        numeric_78_0 amount
        boolean allow
        text hit_rule
        text reason
        jsonb params
        text review_state
        text review_note
        timestamptz reviewed_at
        timestamptz created_at
    }
    wallet_nonces {
        text address PK
        bigint nonce
        timestamptz updated_at
    }

    blocks ||--o{ transfers : "block_number"
    alerts ||--o{ alert_events : "dedup_key"
```

读图方式：

| 分组         | 表                              | 谁写     | 关系                                        |
| ------------ | ------------------------------- | -------- | ------------------------------------------- |
| 链上数据     | `blocks` → `transfers`          | indexer  | 一笔转账属于一个区块（`block_number` 外键） |
| 索引进度     | `scan_cursor`                   | indexer  | 每个 shard 一行，游标只随批次事务推进       |
| 告警生命周期 | `alerts` → `alert_events`       | monitor  | 一条告警有多条事件（按 `dedup_key` 关联）   |
| 消息投递     | `outbox`                        | 所有进程 | 与业务表同事务写入，派发器独立消费          |
| 出金留痕     | `risk_events` / `wallet_nonces` | walletd  | 前者 append-only，后者跨重启保存已用 nonce  |

`PK` 是主键、`UK` 是唯一索引、`FK` 是外键。没有画出的部分索引（keyset 分页用的复合索引）见 3.2 的说明。

### 3.2 表职责与不可变约束

| 表              | 写入方   | 关键约束                                                          |
| --------------- | -------- | ----------------------------------------------------------------- |
| `blocks`        | indexer  | `number` 主键；`parent_hash` 是重组检测的输入                     |
| `transfers`     | indexer  | `(tx_hash, log_index)` 主键 —— 重扫幂等靠它                       |
| `scan_cursor`   | indexer  | 只在 `ApplyBatch` 事务内推进，且只允许严格前进                    |
| `alerts`        | monitor  | `dedup_key` 唯一；状态迁移用 `WHERE state = $from` 做乐观锁       |
| `alert_events`  | monitor  | append-only，一次迁移一行，保留完整历史                           |
| `outbox`        | 所有进程 | `idempotency_key` 唯一索引；`status='pending'` 的部分索引用于派发 |
| `risk_events`   | walletd  | append-only（触发器拒绝对原始字段的 UPDATE）                      |
| `wallet_nonces` | walletd  | 跨重启保存已用 nonce，防重放同一 nonce                            |

**金额为什么是 `NUMERIC(78,0)`**：uint256 的最大值是 78 位十进制。
用 `float64` 存 1e18 就已经丢精度了，用 `BIGINT` 上限是 9.2e18（不到 2 个 ETH 的 wei 数）。

**为什么有一堆 keyset 部分索引**：查询是「按地址 + 时间倒序翻页」，索引列的顺序必须与 `ORDER BY` 完全一致，
否则 PG 会退化成「扫全表 + 排序」。

---

## 4. 仓库结构与阅读顺序

```text
ChainVault/
├── cmd/
│   ├── monitor/            # 实时监控守护进程：订阅 → 状态机 → outbox → 投递
│   ├── indexer/            # 索引器 + 查询 API（同进程）
│   └── walletd/            # 出金守护进程：风控 → 签名 → 广播
├── internal/
│   ├── config/             # 环境变量 → 强类型配置（env 原语 + 各进程 Load*）
│   ├── httpserver/         # HTTP 生命周期：超时、优雅停机、一致性装配
│   ├── logx/               # slog 封装：JSON + trace_id 贯穿
│   ├── apperr/             # 领域错误分型 + 可重试语义
│   ├── metrics/            # Prometheus 指标出口
│   ├── chain/              # 链抽象：业务类型 + 窄接口（零 SDK 依赖）
│   │   ├── eth/            # 以太坊实现：reader / batch / subscribe / logs / txbuild
│   │   └── ethereum/       # ChainDriver 组合（GetBlock / SendTx / Health）
│   ├── evm/                # 地址派生、EIP-55、签名恢复、ERC-20 解码
│   ├── rpc/                # JSON-RPC 客户端：两级限流 + 退避重试 + 批量调用
│   ├── audit/              # 资金流入判定 + 哈希链审计日志
│   ├── monitor/            # 阈值过滤 / 多目标监听 / 断流补扫
│   ├── indexer/            # 扫描器：分批、并发、重组回滚、双游标
│   ├── store/              # PG 仓储：数据与游标同事务；查询读模型；查询缓存
│   ├── api/                # 只读查询 API：参数校验 + keyset 分页
│   ├── wallet/             # HD 派生 / 信封加密 / nonce 分配 / 出金编排
│   ├── risk/               # 风控闸门：规则链 + 留痕 + Redis/内存实现
│   └── alert/              # 状态机 / Transactional Outbox / 三通道分发 / 对账
├── migrations/             # 0001–0007，每步都有 up/down
├── deploy/                 # compose（本地依赖）+ prometheus 规则 + grafana 面板
├── tools/addr/             # EIP-55 校验和转换小工具
└── docs/                   # 设计文档与运维手册
```

**想改哪一块，看哪里**：

| 你要做的事         | 从这几个文件开始                                        |
| ------------------ | ------------------------------------------------------- |
| 换一条链（非 EVM） | `internal/chain/*.go` 的接口 → 新实现一个 `ChainDriver` |
| 加一个告警通道     | `internal/alert/dispatch.go` 实现 `Channel`             |
| 改风控规则         | `internal/risk/gate.go` 的规则链                        |
| 调索引吞吐         | `internal/indexer/scanner.go` 的 `Config`               |
| 加一个查询维度     | `internal/store/query.go` + `migrations/`（拼一个索引） |

---

## 5. 快速开始

```bash
# 1. 生成 .env（从 .env.example 复制 + 填入本机随机数据库密码）
make env

# 2. 起本地依赖：postgres:17 / redis:7 / geth --dev
make up

# 3. 把 geth dev 账户地址（转成 EIP-55 校验和格式）写入 .env
make accounts

# 4. 建表
make migrate

# 5. 跑测试与静态检查
make test-race
make lint

# 6. 跑服务
make run-indexer        # 索引器 + 查询 API（127.0.0.1:8080）
make run-monitor        # 实时监控（需要 WS_URL 与 MONITOR_TARGETS）
make run-walletd        # 出金（需要 WALLET_MNEMONIC 与主密钥）

# 停止
make down
```

`.env` 含数据库密码与私钥，**已在 `.gitignore` 中**，绝不入库；只有 `.env.example`（纯占位值）进版本库。

### 5.1 环境变量分组

| 分组   | 变量                                                                                                                                                                                                     |
| ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 通用   | `DATABASE_URL` `REDIS_URL` `RPC_URL` `CHAIN_ID`                                                                                                                                                          |
| 索引器 | `INDEXER_SHARD` `INDEXER_START_BLOCK` `INDEXER_BATCH_SIZE` `INDEXER_CHUNK_SIZE` `INDEXER_CONCURRENCY` `INDEXER_CONFIRMED_LAG` `INDEXER_MAX_ROLLBACK_DEPTH` `INDEXER_TOKENS` `API_ADDR` `QUERY_CACHE_TTL` |
| 监控   | `WS_URL` `MONITOR_TARGETS` `MONITOR_CONFIRMATIONS` `MONITOR_FINALITY` `MONITOR_POLL_INTERVAL` `MONITOR_BACKFILL_FROM` `MONITOR_RELOAD_INTERVAL` `MONITOR_METRICS_ADDR` `ALERT_WEBHOOK_URL`               |
| 出金   | `WALLET_MNEMONIC` `WALLET_ADDRESS_INDEX` `WALLET_MASTER_KEYS` `WALLET_MASTER_KEY_ID` `WALLETD_ADDR` `WALLET_GAS_FEE_CAP` `WALLET_GAS_TIP_CAP` `AUDIT_LOG_PATH`                                           |
| 风控   | `RISK_PER_TX_LIMIT` `RISK_DAILY_LIMIT` `RISK_RATE_BURST` `RISK_RATE_PER_SEC` `RISK_DENY_LIST` `RISK_ALLOW_LIST`                                                                                          |
| outbox | `OUTBOX_WORKERS` `OUTBOX_BATCH_SIZE` `OUTBOX_MAX_ATTEMPTS`                                                                                                                                               |
| 可观测 | `METRICS_ADDR` `MONITOR_METRICS_ADDR`                                                                                                                                                                    |

`MONITOR_TARGETS` 的格式是 `name:token:min_tokens:decimals`，逗号分隔：

```bash
MONITOR_TARGETS="usdt:0xdAC17F…:100000:6, weth:0xC02aaA…:50:18"
```

`min_tokens` 写人类可读数量，程序按 `decimals` 换算成最小单位 —— 阈值只有一个出处。

### 5.2 容器化部署

三个进程共用一份 `Dockerfile`，用 `TARGET` 选择子命令（镜像内只有该二进制）：

```bash
docker build --build-arg TARGET=indexer -t chainvault-indexer:$(git rev-parse --short HEAD) .
docker build --build-arg TARGET=monitor -t chainvault-monitor:$(git rev-parse --short HEAD) .
docker build --build-arg TARGET=walletd -t chainvault-walletd:$(git rev-parse --short HEAD) .

IMAGE_TAG=$(git rev-parse --short HEAD) docker compose \
  -f deploy/docker-compose.prod.yml --env-file .env up -d
```

生产编排里三个进程的端口都只绑宿主机回环，对外必须经过反向代理：

| 进程      | 入口     | 端口                        | 说明                                                          |
| --------- | -------- | --------------------------- | ------------------------------------------------------------- |
| `indexer` | 查询 API | `API_PORT` 8080             | 只读查询，可水平扩展                                          |
| `indexer` | 指标     | `METRICS_PORT` 9090         | `/metrics` + `/healthz`                                       |
| `monitor` | 指标     | `MONITOR_METRICS_PORT` 9091 | 订阅数、告警、outbox                                          |
| `walletd` | 查询 API | `WALLETD_PORT` 8081         | 出金、加速/取消、风控复核；必须由反向代理做鉴权，绝不直接对外 |
| `walletd` | 指标     | `WALLET_METRICS_PORT` 9092  | 广播结果、outbox                                              |

`walletd` 是唯一持有私钥的进程；审计日志写在独立数据卷（`auditdata`）上，
容器根文件系统是只读的。

---

## 6. 可观测性

### 6.1 指标（`chainvault_` 前缀）

| 指标                                            | 类型      | 该报警的信号                                 |
| ----------------------------------------------- | --------- | -------------------------------------------- |
| `chainvault_chain_height{shard}`                | gauge     | 10 分钟不涨 → 索引器卡住或节点挂了           |
| `chainvault_subscription_count`                 | gauge     | 掉到 0 → 监听链路已断（最危险：进程还活着）  |
| `chainvault_broadcast_total{outcome}`           | counter   | `failed` 持续上升 → 出金通道异常             |
| `chainvault_outbox_dispatch_total{result}`      | counter   | `dead` 出现 → 有消息永久投递失败，需要人处理 |
| `chainvault_rpc_requests_total{method,outcome}` | counter   | 某方法 `error` 占比升高 → 节点降级或限流     |
| `chainvault_alert_latency_seconds`              | histogram | p99 上升 → 告警投递变慢                      |

每个指标都能对应一个运维动作；不能对应的没有暴露。

### 6.2 日志

结构化 JSON，全链路带 `trace_id`。密钥、助记词、私钥永远不会出现在日志里
（`logx.Sensitive` 是最后一道兜底，而不是唯一一道）。

### 6.3 运维手册

| 现象         | 排查顺序                                                                              |
| ------------ | ------------------------------------------------------------------------------------- |
| 索引不动     | `chain_height` → 索引器日志里的 `scan batch failed` 与 `retryable` 字段               |
| 告警不来     | `subscription_count` → outbox 里 `status='dead'` 的行 → `last_error`                  |
| 出金被拒     | `risk_events` 里按 `request_id` 查 `hit_rule` 与 `reason`，复核进度看 `/risk/pending` |
| 交易卡在池里 | `POST /replace`（`speedup` 提 gas，`cancel` 置零自转）；审计里有新旧哈希              |
| 出金广播失败 | 审计日志（哈希链）→ `apperr.IsRetryable` 对应的类别                                   |
| 数据对不上   | `scan_cursor` 的 `scanned_block` vs `confirmed_block` vs 链头                         |

详见 [`docs/runbook.md`](docs/runbook.md)。

---

## 7. 测试

```bash
make test          # 单元测试（零外部依赖）
make test-race     # 竞态检测
make test-it       # 集成测试（需要 make up 起的 postgres / redis / geth）
make lint          # gofmt + go vet + golangci-lint
```

测试策略：

- **领域层零网络**：`chain.Fake` 提供可注入延迟、错误、脚本化返回序列的桩，
  重试与重连逻辑不需要真节点就能测。
- **基础设施层靠集成测试**：SQL 的执行计划、`FOR UPDATE SKIP LOCKED` 的并发语义、
  哈希链审计的篡改检测，只有真 PostgreSQL / Redis 能验证。
- **每个「不变量」都有对应测试**：批次原子性、重组回滚、状态迁移白名单、
  outbox 至少一次 + 幂等、风控规则优先级。

---

## 8. 设计原则落地

| 原则                 | 在这个项目里的具体形态                                                            |
| -------------------- | --------------------------------------------------------------------------------- |
| **SRP**              | `state.go` 只管迁移合法性，`notify.go` 只管翻译成消息，`outbox.go` 只管投递       |
| **OCP**              | 加告警通道 = 实现 `Channel`；加风控规则 = 实现 `Rule`；都不改调用方               |
| **LSP**              | `risk` 的 Redis/内存实现、`alert` 的 Webhook/Email/Log/File 通道互相可替换        |
| **ISP**              | `Source` / `CursorStore` / `ChainView` / `Broadcaster` 都是 2–4 个方法的窄接口    |
| **DIP**              | 领域包只依赖自己定义的接口；pgx / go-ethereum 只在基础设施层出现                  |
| **LoD**              | `Withdrawer` 只和 `Signer` / `Broadcaster` / `RiskChecker` 说话，不穿透去碰链或库 |
| **CRP**              | 复用靠组合：`chain/ethereum.Driver` = `eth.Reader` + `eth.Subscriber`，无继承     |
| **把正确性做进结构** | 游标只能通过 `ApplyBatch` 推进；状态迁移只能通过 `Transit`；调用方没有绕过的入口  |

---

## 9. 已知限制与下一步

| 项               | 现状                                                            | 建议                                              |
| ---------------- | --------------------------------------------------------------- | ------------------------------------------------- |
| 签名器           | 助记词在本地，签名前置/解密都走信封（`hdSigner` + `Sealer`）    | 生产换成 KMS / HSM 实现 `wallet.Signer`，接口不变 |
| 替换交易         | `/replace` 依赖节点 `eth_getRawTransactionByHash`               | 不支持该方法的节点可由调用方直接提交原始交易      |
| 监控目标热更新   | `MONITOR_RELOAD_INTERVAL>0` 时按 `MONITOR_TARGETS` 增量起停目标 | 生产可接配置中心（Consul/Nacos）作为目标来源      |
| 多链并行         | 每个进程绑定单条链                                              | 按 `shard` 分片，多实例共享一套库                 |
| 索引器横向扩展   | 单实例推进单分片游标                                            | `scan_cursor.shard` 已支持多分片，需加分片分配器  |
| 补扫与订阅的交界 | 启动补扫 + 断线重连前自动补扫（`Watcher.CatchUp`）              | 补扫窗口可加持久化游标，避免进程重启后从头补      |

---

## 10. 文档索引

| 文档                                                                 | 内容                          |
| -------------------------------------------------------------------- | ----------------------------- |
| [`docs/ChainVault-0到1任务蓝图.md`](docs/ChainVault-0到1任务蓝图.md) | 任务拆解与每项的验收标准      |
| [`docs/T6.4-query-api.md`](docs/T6.4-query-api.md)                   | 查询 API 的参数语义与分页设计 |
| [`docs/runbook.md`](docs/runbook.md)                                 | 故障排查与发布预案            |
| [`docs/perf.md`](docs/perf.md)                                       | 性能优化前后对比（benchstat） |
| [`docs/security-checklist.md`](docs/security-checklist.md)           | 安全检查清单                  |
| [`docs/load-test.md`](docs/load-test.md)                             | 压测方案与结果                |
