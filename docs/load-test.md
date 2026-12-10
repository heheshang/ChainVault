# Load 测试脚本（T9.2 的一部分：优化前后的 P50/P99 都要记录）

本文档说明如何复现 `docs/perf.md` 里的压测数字，以及每个步骤在读什么。

## 前置

- 索引器指向一个已追平（或接近追平）的链，避免把「扫块」的耗时混进「查询」延迟。
- `API_ADDR=127.0.0.1:8080`（查询 API）与 `METRICS_ADDR=127.0.0.1:9091`（指标）已设置。
- 压测工具：`hey`（推荐）或 `ab`（macOS 自带，但功能较少）。

## 1. 查询 API 延迟（单请求 P99 < 50ms 是蓝图的通关线）

```bash
# /transfers 一页（默认 limit 50）
hey -n 20000 -c 20 -q 0 'http://127.0.0.1:8080/transfers?limit=50'

# /meta 索引进度
hey -n 20000 -c 20 'http://127.0.0.1:8080/meta'
```

读 hey 输出的 `Latency distribution`：重点是 P50/P99，不是平均值
（平均值会被少数快请求拉低，掩盖长尾）。

## 2. 同负载再压一次带缓存的版本

打开 `QUERY_CACHE_TTL=5s` 后重启索引器，重复上面的命令。
对比两次的 P99 与 Requests/sec，把结果贴进 `docs/perf.md` 的表格。

## 3. 连接池对照

```bash
INDEXER_DB_MAX_CONNS=4  go run ./cmd/indexer &   # 压一轮
INDEXER_DB_MAX_CONNS=16 go run ./cmd/indexer &   # 再压一轮
```

或用仓库内的基准（自动读 `DATABASE_URL`）：

```bash
set -a; . ./.env; set +a
go test -run '^$' -bench BenchmarkPoolSizing -benchtime=2s ./internal/store/
```

## 4. 记录模板

| 场景 | 并发 | P50 | P99 | RPS |
| --- | --- | --- | --- | --- |
| /transfers（无缓存） | 20 | | | |
| /transfers（缓存 5s） | 20 | | | |
| /meta | 20 | | | |

> 没有前后数据的优化等于没优化（蓝图 12.1）。任何一处改动都要有这张表的一次新行。
