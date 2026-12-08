// 本文件是 T3.3 的性能对比基准。
//
// # 跑法
//
//	go test -bench=BenchmarkBalances -benchmem ./internal/chain/eth/
//
// # 两种模式
//
// 默认跑【本地假节点】（httptest）：不需要链，任何机器都能复现，
// 测的是"我们的实现省了多少次往返"。
//
// 要对着真实 dev 链跑（P3 通关标准要求），用环境变量指定：
//
//	CHAINVAULT_RPC=http://127.0.0.1:8545 go test -bench=BenchmarkBalances -benchmem ./internal/chain/eth/
//
// # 为什么假节点也有意义
//
// 逐个调 vs 批量调的差距，**本质上就是往返次数的差距**：
//
//	逐个：N 次 HTTP 往返
//	批量：ceil(N/batchSize) 次 HTTP 往返
//
// 假节点把 RTT 固定住，测出来的倍数就是"调用次数被砍掉了多少"。
// 真实节点的 RTT 更大（网络 + 节点排队），倍数只会更悬殊。
//
// # 怎么读这两份数据
//
//	ns/op        每次操作（一次 100 地址查询）的耗时
//	allocs/op    每次操作的堆分配
//	balances/    每次操作查到的地址数（自定义指标）
//
// 关键不是 ns/op 差多少，而是 **balances/ 差多少** —— 那就是
// 调用次数的压缩比。
package eth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/rpc"
)

// ============================================================
// 环境开关
// ============================================================

// envRPCEndpoint 指向真实节点；为空时用本地假节点。
const envRPCEndpoint = "CHAINVAULT_RPC"

// benchAddrCount 是对比表里的地址数量（100，对齐 P3 通关标准）。
const benchAddrCount = 100

// benchBatchSize 是批量模式下的批次大小。
const benchBatchSize = 100

// ============================================================
// 假节点
// ============================================================

// benchServer 是一个记录请求数的假节点。
//
// 它按 JSON-RPC 规范处理请求：
//   - 单条请求（一个 JSON 对象）→ 单条响应
//   - 批量请求（一个 JSON 数组）→ 批量响应（乱序返回，模拟真实节点）
//
// 延迟用 benchServerLatency 模拟，用来模拟真实 RTT。
type benchServer struct {
	*httptest.Server

	// requests 记录收到的 HTTP 请求总数。
	requests atomic.Int64
	// batchRequests 记录收到的批量请求数。
	batchRequests atomic.Int64
	// singleRequests 记录收到的单条请求数。
	singleRequests atomic.Int64
}

// benchServerLatency 是每次请求的模拟处理耗时。
var benchServerLatency = 0 * time.Millisecond

func newBenchServer(tb testing.TB) *benchServer {
	tb.Helper()
	s := &benchServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if benchServerLatency > 0 {
			time.Sleep(benchServerLatency)
		}
		body, _ := io.ReadAll(r.Body)

		// 先看是不是数组：是数组就是批量请求。
		trimmed := trimSpace(body)
		if len(trimmed) > 0 && trimmed[0] == '[' {
			s.batchRequests.Add(1)
			var reqs []benchWireReq
			if err := json.Unmarshal(body, &reqs); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			// 逆序返回，模拟真实节点的不保证顺序。
			out := make([]map[string]any, 0, len(reqs))
			for i := len(reqs) - 1; i >= 0; i-- {
				out = append(out, map[string]any{
					"jsonrpc": "2.0",
					"id":      reqs[i].ID,
					"result":  "0xde0b6b3a7640000",
				})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
			return
		}

		s.singleRequests.Add(1)
		var req benchWireReq
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  "0xde0b6b3a7640000",
		})
	}))
	tb.Cleanup(s.Close)
	return s
}

// benchWireReq 是假节点认的请求格式。
type benchWireReq struct {
	ID     int64  `json:"id"`
	Method string `json:"method"`
	Params []any  `json:"params"`
}

// trimSpace 去掉首尾空白。
func trimSpace(b []byte) []byte {
	i := 0
	for i < len(b) && (b[i] == ' ' || b[i] == '\n' || b[i] == '\r' || b[i] == '\t') {
		i++
	}
	j := len(b)
	for j > i && (b[j-1] == ' ' || b[j-1] == '\n' || b[j-1] == '\r' || b[j-1] == '\t') {
		j--
	}
	return b[i:j]
}

// ============================================================
// 基准辅助
// ============================================================

// benchAddrs 生成 n 个不同的合法地址。
func benchAddrs(n int) []chain.Address {
	out := make([]chain.Address, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, chain.NormalizeAddress(fmt.Sprintf("0x%040x", i+1)))
	}
	return out
}

// benchReader 造一个 Reader。
//
// endpoint 为空时起本地假节点；否则用真实节点。
func benchReader(tb testing.TB, endpoint string) (*Reader, func()) {
	tb.Helper()
	if endpoint == "" {
		srv := newBenchServer(tb)
		c, err := rpc.New(rpc.Config{
			Endpoint:      srv.URL,
			GlobalRate:    100000,
			GlobalBurst:   100000,
			EndpointRate:  100000,
			EndpointBurst: 100000,
		})
		if err != nil {
			tb.Fatalf("创建 rpc client 失败: %v", err)
		}
		return NewBatchReader(c, NewBatchCaller(c)), func() {}
	}
	c, err := rpc.New(rpc.Config{
		Endpoint:      endpoint,
		GlobalRate:    100000,
		GlobalBurst:   100000,
		EndpointRate:  100000,
		EndpointBurst: 100000,
		Timeout:       30 * time.Second,
	})
	if err != nil {
		tb.Fatalf("创建 rpc client 失败: %v", err)
	}
	return NewBatchReader(c, NewBatchCaller(c)), func() {}
}

// benchRealBlock 取真实节点的当前块高（真实模式用）。
func benchRealBlock(tb testing.TB, r *Reader) uint64 {
	tb.Helper()
	block, err := r.BlockNumber(context.Background())
	if err != nil {
		tb.Skipf("无法获取块高（节点不可达？）: %v", err)
	}
	return block
}

// ============================================================
// 基准 1：逐个调 vs 批量调
// ============================================================

// BenchmarkBalances 逐个调 vs 批量调的对比。
//
// 两个子基准共享同一批地址、同一块高、同一个节点：
//
//	BenchmarkBalances/sequential-8  逐个调（100 次往返）
//	BenchmarkBalances/batch-8       批量调（1 次往返）
//
// 差距来自往返次数，而不是"批量这个魔法"。
func BenchmarkBalances(b *testing.B) {
	endpoint := os.Getenv(envRPCEndpoint)

	for _, n := range []int{10, 100} {
		addrs := benchAddrs(n)

		b.Run(fmt.Sprintf("sequential/%d", n), func(b *testing.B) {
			r, cleanup := benchReader(b, endpoint)
			defer cleanup()
			block := uint64(testBlock)
			if endpoint != "" {
				block = benchRealBlock(b, r)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for _, a := range addrs {
					if _, err := r.BalanceAt(context.Background(), a, block); err != nil {
						b.Fatalf("BalanceAt 失败: %v", err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(n), "balances/op")
		})

		b.Run(fmt.Sprintf("batch/%d", n), func(b *testing.B) {
			r, cleanup := benchReader(b, endpoint)
			defer cleanup()
			if err := r.SetBatchSize(benchBatchSize); err != nil {
				b.Fatalf("SetBatchSize 失败: %v", err)
			}
			block := uint64(testBlock)
			if endpoint != "" {
				block = benchRealBlock(b, r)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				balances, err := r.BalancesAt(context.Background(), addrs, block)
				if err != nil {
					b.Fatalf("BalancesAt 失败: %v", err)
				}
				if len(balances) != n {
					b.Fatalf("余额数 = %d, 期望 %d", len(balances), n)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(n), "balances/op")
		})
	}
}

// BenchmarkBalancesRequestCount 直接量"往返次数"这个根因指标。
//
// ns/op 受机器负载影响大，requests/op 不受影响 ——
// 它就是"调用次数被砍掉了多少"的直接证据。
func BenchmarkBalancesRequestCount(b *testing.B) {
	endpoint := os.Getenv(envRPCEndpoint)
	if endpoint != "" {
		b.Skip("真实节点无法统计请求数（本基准只对假节点有意义）")
	}
	addrs := benchAddrs(benchAddrCount)

	b.Run("sequential", func(b *testing.B) {
		srv := newBenchServer(b)
		c, _ := rpc.New(rpc.Config{
			Endpoint:      srv.URL,
			GlobalRate:    100000,
			GlobalBurst:   100000,
			EndpointRate:  100000,
			EndpointBurst: 100000,
		})
		r := NewReader(c)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, a := range addrs {
				if _, err := r.BalanceAt(context.Background(), a, testBlock); err != nil {
					b.Fatalf("BalanceAt 失败: %v", err)
				}
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(srv.requests.Load()), "requests/op")
	})

	b.Run("batch", func(b *testing.B) {
		srv := newBenchServer(b)
		c, _ := rpc.New(rpc.Config{
			Endpoint:      srv.URL,
			GlobalRate:    100000,
			GlobalBurst:   100000,
			EndpointRate:  100000,
			EndpointBurst: 100000,
		})
		r := NewBatchReader(c, NewBatchCaller(c))
		_ = r.SetBatchSize(benchBatchSize)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := r.BalancesAt(context.Background(), addrs, testBlock); err != nil {
				b.Fatalf("BalancesAt 失败: %v", err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(srv.requests.Load()), "requests/op")
	})
}

// BenchmarkBalancesBatchSizes 扫一遍批次大小，看"批量不是越大越好"。
//
// 预期：批次从 1 → 100 收益巨大（往返数从 100 降到 1），
// 100 → 1000 收益趋近于 0（往返数本来就是 1），
// 再往上只会让单批响应体变大、失败重发浪费更多。
func BenchmarkBalancesBatchSizes(b *testing.B) {
	endpoint := os.Getenv(envRPCEndpoint)
	addrs := benchAddrs(benchAddrCount)

	for _, size := range []int{1, 10, 50, 100, 500} {
		b.Run(fmt.Sprintf("size-%d", size), func(b *testing.B) {
			r, cleanup := benchReader(b, endpoint)
			defer cleanup()
			if err := r.SetBatchSize(size); err != nil {
				b.Fatalf("SetBatchSize 失败: %v", err)
			}
			block := uint64(testBlock)
			if endpoint != "" {
				block = benchRealBlock(b, r)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := r.BalancesAt(context.Background(), addrs, block); err != nil {
					b.Fatalf("BalancesAt 失败: %v", err)
				}
			}
			b.StopTimer()
		})
	}
}

// ============================================================
// 对比表工具
// ============================================================

// TestBenchComparisonTable 打印"100 地址余额查询耗时对比表"。
//
// 这是 P3 通关标准要求的交付物：一份能直接贴进提交说明的对比表。
//
// 默认对本地假节点跑（保证 CI 也能跑）；设 CHAINVAULT_RPC
// 则对真实 dev 链跑。
//
//	go test -run=TestBenchComparisonTable -v ./internal/chain/eth/
func TestBenchComparisonTable(t *testing.T) {
	endpoint := os.Getenv(envRPCEndpoint)
	addrs := benchAddrs(benchAddrCount)

	// 逐个调。
	r1, cleanup1 := benchReader(t, endpoint)
	defer cleanup1()
	block := uint64(testBlock)
	if endpoint != "" {
		block = benchRealBlock(t, r1)
	}

	const rounds = 20
	var seqDur, batchDur time.Duration

	seqStart := time.Now()
	for i := 0; i < rounds; i++ {
		for _, a := range addrs {
			if _, err := r1.BalanceAt(context.Background(), a, block); err != nil {
				t.Fatalf("BalanceAt 失败: %v", err)
			}
		}
	}
	seqDur = time.Since(seqStart)

	// 批量调。
	r2, cleanup2 := benchReader(t, endpoint)
	defer cleanup2()
	if err := r2.SetBatchSize(benchBatchSize); err != nil {
		t.Fatalf("SetBatchSize 失败: %v", err)
	}

	batchStart := time.Now()
	for i := 0; i < rounds; i++ {
		balances, err := r2.BalancesAt(context.Background(), addrs, block)
		if err != nil {
			t.Fatalf("BalancesAt 失败: %v", err)
		}
		if len(balances) != benchAddrCount {
			t.Fatalf("余额数 = %d, 期望 %d", len(balances), benchAddrCount)
		}
	}
	batchDur = time.Since(batchStart)

	seqQPS := float64(rounds*benchAddrCount) / seqDur.Seconds()
	batchQPS := float64(rounds*benchAddrCount) / batchDur.Seconds()

	target := endpoint
	if target == "" {
		target = "本地假节点 (httptest)"
	}

	fmt.Printf("\n=== %d 地址余额查询耗时对比 (%d 轮, 目标: %s) ===\n",
		benchAddrCount, rounds, target)
	fmt.Printf("%-14s %14s %12s %10s\n", "模式", "总耗时", "QPS(地址/s)", "相对倍数")
	fmt.Printf("%-14s %14s %12.1f %10s\n",
		"逐个调", seqDur.String(), seqQPS, "1.00x")
	fmt.Printf("%-14s %14s %12.1f %10s\n",
		"批量调", batchDur.String(), batchQPS,
		strconv.FormatFloat(batchQPS/seqQPS, 'f', 2, 64)+"x")
	fmt.Printf("单次 100 地址：逐个 %s，批量 %s\n",
		(seqDur / rounds).String(), (batchDur / rounds).String())
	fmt.Println()
}

// ============================================================
// 结果正确性对照
// ============================================================

// TestSequentialAndBatchAgree 验证批量与逐个的结果完全一致。
//
// 性能对比的前提是"结果一样"。结果不一样的"更快"没有意义。
func TestSequentialAndBatchAgree(t *testing.T) {
	endpoint := os.Getenv(envRPCEndpoint)
	addrs := benchAddrs(50)

	r, cleanup := benchReader(t, endpoint)
	defer cleanup()
	block := uint64(testBlock)
	if endpoint != "" {
		block = benchRealBlock(t, r)
	}

	seq := make(map[chain.Address]*big.Int)
	for _, a := range addrs {
		bal, err := r.BalanceAt(context.Background(), a, block)
		if err != nil {
			t.Fatalf("BalanceAt 失败: %v", err)
		}
		seq[a] = bal
	}

	batch, err := r.BalancesAt(context.Background(), addrs, block)
	if err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}
	if len(batch) != len(seq) {
		t.Fatalf("结果数 = %d, 期望 %d", len(batch), len(seq))
	}
	for a, want := range seq {
		got, ok := batch[a]
		if !ok {
			t.Fatalf("地址 %s 缺失", a)
		}
		if got.Cmp(want) != 0 {
			t.Fatalf("地址 %s 余额 = %s, 期望 %s", a, got, want)
		}
	}
}
