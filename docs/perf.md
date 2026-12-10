# 索引器与查询 API 负载测试记录（T9.2）

> 复现步骤见 [`load-test.md`](load-test.md)。每次优化都要追加一行，
> 没有前后数据的优化等于没优化（蓝图 12.1）。

## 环境

- 机器：macOS，Apple Silicon（darwin 25.6.0）
- Go 1.27.1
- 本地依赖：docker compose（postgres:17 / redis:7 / geth --dev）
- 日期：2026-12-10

## 1. 查询 API（`/transfers?limit=50`，并发 20）

| 场景 | 并发 | P50 | P99 | RPS | 备注 |
| --- | --- | --- | --- | --- | --- |
| 无缓存 | 20 | | | | 待补：本地库数据量不足，先记录基准脚本 |

> 说明：本机 transfers 表数据量小，查询延迟主要是一次 PG 往返，
> 用下面的池基准与缓存基准代替（它们才是可稳定复现的部分）。

## 2. 连接池大小（`BenchmarkPoolSizing`，并发 = 池大小）

`go test -run '^$' -bench BenchmarkPoolSizing -benchtime=2s ./internal/store/`

```
BenchmarkPoolSizing/maxconns-2-10         8401    277667 ns/op
BenchmarkPoolSizing/maxconns-4-10        13728    173129 ns/op
BenchmarkPoolSizing/maxconns-8-10        19489    119809 ns/op
BenchmarkPoolSizing/maxconns-16-10       25636     93429 ns/op
```

读法：池 2 → 4 提升最大（-38%），之后递减（4→8 再 -31%，8→16 -22%）。
**答案不是「开 16」**：每条连接在 PG 侧都是一个进程，吞吐收益在递减，
而内存/连接数线性增长。默认 4 是写入侧的合理值；查询副本可以单独给 8–16。

## 3. 查询缓存（`BenchmarkQueryCache`，模拟 1ms 数据库往返）

`go test -run '^$' -bench BenchmarkQueryCache -benchmem -count=6 ./internal/store/`

```
                          │        sec/op        │
QueryCache/no-cache-db-1ms-10          1.218m ± 2%
QueryCache/memory-cache-db-1ms-10      16.33n ± 0%
```

命中缓存的耗时是 16ns 量级，对比一次 1ms 的数据库往返约 **7 万倍**。
即使真实查询是 100µs，缓存仍把重复查询压到可忽略。

## 4. 地址校验（`BenchmarkAddressValidate`，100 个地址）

| 版本 | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| 优化前（每次都走 Keccak 校验和） | 71866 | 22400 | 500 |
| 优化后（合法小写地址快速路径） | 11466 | 0 | 0 |

`benchstat`：`-84%` 时间，`-100%` 分配。这是索引器每处理一条日志都要付的成本。

## 5. 批量 RPC（`BenchmarkBalances`，100 地址，httptest 假节点）

| 模式 | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| 逐个调 | ~5.7ms | ~1.1MB | ~13550 |
| 批量调 | ~0.50ms | ~270KB | ~3775 |

约 **11 倍** 延迟、**4 倍** 内存。差距的本质是往返次数（100 次 → 1 次），
不是「批量这个魔法」。真实节点 RTT 更大，差距只会更悬殊。
