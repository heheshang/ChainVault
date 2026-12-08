package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/apperr"
)

// ============================================================
// 假节点
// ============================================================

// batchServer 是一个按 id 回包的假 JSON-RPC 节点。
//
// 它会【乱序】返回响应 —— 这是真实节点的行为（规范只保证 id 匹配，
// 不保证顺序），也正是"按顺序匹配响应会错配地址"的根源。
type batchServer struct {
	*httptest.Server

	mu       sync.Mutex
	requests [][]batchReq

	// failFor 是要失败的【参数值】集合：第一个参数等于键的元素会失败。
	//
	// 用参数而不是 id 做键，是因为 id 每次调用都在递增，
	// 按 id 注入失败只对第一次调用有效。
	failFor map[string]string

	// requestCount 记录收到的批量请求数。
	requestCount atomic.Int64

	// singleCount 记录收到的单条请求数。
	singleCount atomic.Int64

	// failFirstN 让前 N 次批量请求返回 503。
	failFirstN int
}

type batchReq struct {
	ID     int64  `json:"id"`
	Method string `json:"method"`
	Params []any  `json:"params"`
}

func newBatchServer(t *testing.T) *batchServer {
	t.Helper()
	s := &batchServer{failFor: map[string]string{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqs []batchReq
		if err := json.NewDecoder(r.Body).Decode(&reqs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.requests = append(s.requests, reqs)
		failFirst := s.failFirstN > 0
		if failFirst {
			s.failFirstN--
		}
		s.mu.Unlock()

		if failFirst {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		s.requestCount.Add(1)

		// 逆序返回，模拟真实节点的乱序响应。
		out := make([]map[string]any, 0, len(reqs))
		for i := len(reqs) - 1; i >= 0; i-- {
			req := reqs[i]
			key := ""
			if len(req.Params) > 0 {
				key, _ = req.Params[0].(string)
			}
			s.mu.Lock()
			msg, shouldFail := s.failFor[key]
			s.mu.Unlock()
			if shouldFail {
				out = append(out, map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error": map[string]any{
						"code":    -32000,
						"message": msg,
					},
				})
				continue
			}
			out = append(out, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  "0xde0b6b3a7640000",
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *batchServer) batchRequests() [][]batchReq {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]batchReq, len(s.requests))
	copy(out, s.requests)
	return out
}

// ============================================================
// 验收 1：批量能合并成一次请求
// ============================================================

// TestBatchCallContextMergesIntoOneRequest 验证 50 个调用合成 1 次 HTTP。
func TestBatchCallContextMergesIntoOneRequest(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := make([]*BatchElem, 50)
	for i := range elems {
		elems[i] = &BatchElem{
			Method: "eth_getBalance",
			Params: []any{fmt.Sprintf("0x%040x", i), "0x10"},
		}
	}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("BatchCallContext 失败: %v", err)
	}

	if got := srv.requestCount.Load(); got != 1 {
		t.Fatalf("批量请求数 = %d, 期望 1", got)
	}
	for i, e := range elems {
		if e.Err != nil {
			t.Fatalf("元素 %d 失败: %v", i, e.Err)
		}
		if string(e.Result) != `"0xde0b6b3a7640000"` {
			t.Fatalf("元素 %d 结果 = %s", i, e.Result)
		}
	}
}

// TestBatchCallContextMatchesByIDNotOrder 验证响应按 id 匹配而不是按顺序。
//
// 这是本文件最关键的一条：真实节点不保证顺序返回，
// 假节点故意逆序返回。如果实现按顺序匹配，地址与余额就会错配 ——
// 而错配出来的余额是"看起来完全正常的数字"，不会有任何报错。
func TestBatchCallContextMatchesByIDNotOrder(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := make([]*BatchElem, 5)
	for i := range elems {
		elems[i] = &BatchElem{
			Method: "eth_getBalance",
			Params: []any{fmt.Sprintf("addr-%d", i), "0x10"},
		}
	}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("BatchCallContext 失败: %v", err)
	}

	// 所有元素都该成功（逆序响应不该造成错配）。
	for i, e := range elems {
		if e.Err != nil {
			t.Fatalf("元素 %d 失败: %v", i, e.Err)
		}
	}
}

// ============================================================
// 验收 2：逐元素错误
// ============================================================

// TestBatchCallContextReportsPerElementError 验证整批传输成功时，
// 某个元素的错误不会污染其它元素。
func TestBatchCallContextReportsPerElementError(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	// 先跑一次拿到 id，再把某个 id 标记为失败。
	elems := make([]*BatchElem, 3)
	for i := range elems {
		elems[i] = &BatchElem{Method: "eth_getBalance", Params: []any{"a", "0x10"}}
	}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("第一次 BatchCallContext 失败: %v", err)
	}
	srv.mu.Lock()
	srv.failFor["bad-addr"] = "missing trie node"
	srv.mu.Unlock()

	elems2 := make([]*BatchElem, 3)
	for i := range elems2 {
		addr := "a"
		if i == 1 {
			addr = "bad-addr"
		}
		elems2[i] = &BatchElem{Method: "eth_getBalance", Params: []any{addr, "0x10"}}
	}
	// 整批应当"传输成功"（返回 nil），但有一个元素失败。
	if err := c.BatchCallContext(context.Background(), elems2); err != nil {
		t.Fatalf("整批传输应当成功, 实际: %v", err)
	}

	failed := 0
	for i, e := range elems2 {
		if e.Err != nil {
			failed++
			if i != 1 {
				t.Fatalf("失败的元素下标 = %d, 期望 1", i)
			}
			kind, ok := apperr.KindOf(e.Err)
			if !ok || kind != apperr.KindStateUnavailable {
				t.Fatalf("分型 = %v (ok=%v), 期望 KindStateUnavailable", kind, ok)
			}
		}
	}
	if failed != 1 {
		t.Fatalf("失败元素数 = %d, 期望 1", failed)
	}
}

// TestBatchCallContextDoesNotHideErrorsAsSuccess 是"坑"的直接断言：
// 只看返回值（nil）就当成全成功，会把元素级失败漏掉。
//
// 因此契约要求：返回值 nil 只代表传输层成功，元素级失败在 Err 里。
// 这条测试把这个契约钉死。
func TestBatchCallContextDoesNotHideErrorsAsSuccess(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("失败: %v", err)
	}
	srv.mu.Lock()
	srv.failFor["bad-addr"] = "missing trie node"
	srv.mu.Unlock()

	elems2 := []*BatchElem{{Method: "eth_getBalance", Params: []any{"bad-addr", "0x10"}}}
	err = c.BatchCallContext(context.Background(), elems2)
	if err != nil {
		t.Fatalf("传输层应成功: %v", err)
	}
	// 关键：返回值是 nil，但元素级错误必须存在。
	if elems2[0].Err == nil {
		t.Fatal("元素级错误被吞掉了 —— 这正是『不看 BatchElem.Error 就当全成功』的坑")
	}
}

// ============================================================
// 验收 3：整批重试
// ============================================================

// TestBatchCallContextRetriesWholeBatch 验证整批失败时重发整批。
//
// 重试粒度 = 批次：这是要求里明确写的。
// 元素级失败不重试（确定性错误重试无意义）。
func TestBatchCallContextRetriesWholeBatch(t *testing.T) {
	srv := newBatchServer(t)
	srv.failFirstN = 2 // 前两次 503

	c, err := New(Config{
		Endpoint:    srv.URL,
		MaxRetries:  3,
		BaseBackoff: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("整批重试后应成功: %v", err)
	}
	if elems[0].Err != nil {
		t.Fatalf("元素错误 = %v", elems[0].Err)
	}
	// 2 次失败 + 1 次成功 = 3 次请求。
	if got := len(srv.batchRequests()); got != 3 {
		t.Fatalf("请求数 = %d, 期望 3（2 次失败 + 1 次成功）", got)
	}
}

// TestBatchCallContextDoesNotRetryElementError 验证元素级失败不触发整批重发。
//
// 元素级失败通常是确定性的（地址非法、历史状态被裁剪），
// 重发整批只是把同样的错误再要一遍。
func TestBatchCallContextDoesNotRetryElementError(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL, MaxRetries: 3, BaseBackoff: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	if err := c.BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("失败: %v", err)
	}
	srv.mu.Lock()
	srv.failFor["bad-addr"] = "missing trie node"
	srv.mu.Unlock()

	elems2 := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	if err := c.BatchCallContext(context.Background(), elems2); err != nil {
		t.Fatalf("传输层应成功: %v", err)
	}
	if got := len(srv.batchRequests()); got != 2 {
		t.Fatalf("请求数 = %d, 期望 2（元素级失败不重试）", got)
	}
}

// TestBatchCallContextDoesNotRetryNonReadOnly 验证批里混进写方法时不重试。
//
// 整批重发要求批里全是只读调用 —— 否则可能双发。
func TestBatchCallContextDoesNotRetryNonReadOnly(t *testing.T) {
	srv := newBatchServer(t)
	srv.failFirstN = 1

	c, err := New(Config{Endpoint: srv.URL, MaxRetries: 3, BaseBackoff: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{{Method: "eth_sendRawTransaction", Params: []any{"0xdeadbeef"}}}
	if err := c.BatchCallContext(context.Background(), elems); err == nil {
		t.Fatal("期望错误")
	}
	if got := len(srv.batchRequests()); got != 1 {
		t.Fatalf("请求数 = %d, 期望 1（写方法不重试）", got)
	}
}

// ============================================================
// 验收 4：响应体上限
// ============================================================

// TestBatchCallContextRejectsOversizedResponse 验证超限响应被拒绝。
//
// 这就是"批量不是越大越好"的那道闸：批一大，响应体线性膨胀，
// 没有上限的话一个畸形响应就能把内存吃光。
func TestBatchCallContextRejectsOversizedResponse(t *testing.T) {
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 造一个远大于上限的响应。
		blob := make([]byte, 64*1024)
		for i := range blob {
			blob[i] = 'x'
		}
		fmt.Fprintf(w, `[{"jsonrpc":"2.0","id":1,"result":"%s"}]`, blob)
	}))
	t.Cleanup(big.Close)

	c, err := New(Config{Endpoint: big.URL, MaxResponseBytes: 1024})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	err = c.BatchCallContext(context.Background(), elems)
	if err == nil {
		t.Fatal("期望错误：响应体超限")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("错误信息未说明是超限: %v", err)
	}
}

// ============================================================
// 验收 5：边界
// ============================================================

// TestBatchCallContextEmpty 验证空批次是 no-op。
func TestBatchCallContextEmpty(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}
	if err := c.BatchCallContext(context.Background(), nil); err != nil {
		t.Fatalf("空批次不应报错: %v", err)
	}
	if got := srv.requestCount.Load(); got != 0 {
		t.Fatalf("请求数 = %d, 期望 0", got)
	}
}

// TestBatchCallContextResponseCountMismatch 验证响应条目数对不上时报错。
//
// 条目数对不上意味着有请求被节点丢掉了 —— 如果不报错，
// 调用方会把"没查到的地址"当成"余额为 0"。
func TestBatchCallContextResponseCountMismatch(t *testing.T) {
	short := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"jsonrpc": "2.0", "id": 1, "result": "0x1"},
		})
	}))
	t.Cleanup(short.Close)

	c, err := New(Config{Endpoint: short.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}

	elems := []*BatchElem{
		{Method: "eth_getBalance", Params: []any{"a", "0x10"}},
		{Method: "eth_getBalance", Params: []any{"b", "0x10"}},
	}
	if err := c.BatchCallContext(context.Background(), elems); err == nil {
		t.Fatal("期望错误：响应条目数不匹配")
	}
}

// TestBatchCallContextContextCanceled 验证 ctx 取消时立即失败。
func TestBatchCallContextContextCanceled(t *testing.T) {
	srv := newBatchServer(t)
	c, err := New(Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	err = c.BatchCallContext(ctx, elems)
	if err == nil {
		t.Fatal("期望错误：ctx 已取消")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("错误 = %v, 期望 context.Canceled", err)
	}
}

// TestBatchCallContextUnknownID 验证响应里有未知 id 时报错。
func TestBatchCallContextUnknownID(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"jsonrpc": "2.0", "id": 999, "result": "0x1"},
		})
	}))
	t.Cleanup(bad.Close)

	c, err := New(Config{Endpoint: bad.URL})
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}
	elems := []*BatchElem{{Method: "eth_getBalance", Params: []any{"a", "0x10"}}}
	if err := c.BatchCallContext(context.Background(), elems); err == nil {
		t.Fatal("期望错误：未知 id")
	}
}
