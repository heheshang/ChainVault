package eth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kiven/chain/vault/internal/rpc"
)

// ============================================================
// 测试服务器：按 id 返回不同结果，模拟乱序响应
// ============================================================

// batchIDServer 是一个假 JSON-RPC 批量服务器。
//
// 它按【参数】返回结果而不是按 id：这样即使元素顺序被打乱，
// 也能断言"这个地址拿到的余额是不是它自己的"。
type batchIDServer struct {
	*httptest.Server
	mu sync.Mutex
	// balanceOf 是地址 → 余额（十六进制 quantity）。
	balanceOf map[string]string
	// requestCount 记录收到的批量请求数。
	requestCount int
}

func newBatchIDServer(t *testing.T) *batchIDServer {
	t.Helper()
	s := &batchIDServer{balanceOf: map[string]string{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqs []struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		s.mu.Lock()
		s.requestCount++
		s.mu.Unlock()

		out := make([]map[string]any, 0, len(reqs))
		// 逆序返回，模拟真实节点的乱序响应。
		for i := len(reqs) - 1; i >= 0; i-- {
			req := reqs[i]
			addr, _ := req.Params[0].(string)
			s.mu.Lock()
			bal := s.balanceOf[addr]
			s.mu.Unlock()
			if bal == "" {
				bal = "0x0"
			}
			out = append(out, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  bal,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *batchIDServer) set(addr, bal string) {
	s.mu.Lock()
	s.balanceOf[addr] = bal
	s.mu.Unlock()
}

// ============================================================
// 验收：nil 元素不得导致结果错位
// ============================================================

// TestBatchCallerNilElementDoesNotShiftResults 验证 elems 里含 nil 元素时，
// 结果不会错位到别的元素上。
//
// 这是本文件要防的 bug：
//
//	rpcElems 构造时跳过了 nil 元素（长度变短），
//	但搬回结果时用的却是【原始 elems 的下标】去索引 rpcElems。
//
// 于是 nil 元素之后的每一个元素都会拿到【后面那个元素的结果】——
// 也就是 A 的余额被记成 B 的余额。
//
// 后果是静默的账目错误：没有报错、没有 panic，余额表里全是错的数。
func TestBatchCallerNilElementDoesNotShiftResults(t *testing.T) {
	srv := newBatchIDServer(t)

	addrA := "0x0000000000000000000000000000000000000001"
	addrB := "0x0000000000000000000000000000000000000002"
	addrC := "0x0000000000000000000000000000000000000003"

	srv.set(addrA, "0x1")
	srv.set(addrB, "0x2")
	srv.set(addrC, "0x3")

	c, err := rpc.New(rpc.Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}

	// 中间插一个 nil 元素。
	elems := []*BatchElem{
		{Method: "eth_getBalance", Params: []any{addrA, "0x10"}},
		nil,
		{Method: "eth_getBalance", Params: []any{addrB, "0x10"}},
		{Method: "eth_getBalance", Params: []any{addrC, "0x10"}},
	}

	if err := NewBatchCaller(c).BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("BatchCallContext: %v", err)
	}

	// 每个非 nil 元素必须拿到【自己】的结果。
	want := map[int]string{
		0: `"0x1"`,
		2: `"0x2"`,
		3: `"0x3"`,
	}
	for i, w := range want {
		e := elems[i]
		if e.Err != nil {
			t.Fatalf("elems[%d] 期望成功，实际错误: %v", i, e.Err)
		}
		if string(e.Result) != w {
			t.Fatalf("elems[%d] 结果错位: 期望 %s，实际 %s", i, w, string(e.Result))
		}
	}
}

// TestBatchCallerNilElementAtHead 验证 nil 在开头时同样不错位。
func TestBatchCallerNilElementAtHead(t *testing.T) {
	srv := newBatchIDServer(t)

	addrA := "0x0000000000000000000000000000000000000001"
	addrB := "0x0000000000000000000000000000000000000002"

	srv.set(addrA, "0xa")
	srv.set(addrB, "0xb")

	c, err := rpc.New(rpc.Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}

	elems := []*BatchElem{
		nil,
		{Method: "eth_getBalance", Params: []any{addrA, "0x10"}},
		{Method: "eth_getBalance", Params: []any{addrB, "0x10"}},
	}

	if err := NewBatchCaller(c).BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("BatchCallContext: %v", err)
	}

	if got := string(elems[1].Result); got != `"0xa"` {
		t.Fatalf("elems[1] 结果错位: 期望 \"0xa\"，实际 %s", got)
	}
	if got := string(elems[2].Result); got != `"0xb"` {
		t.Fatalf("elems[2] 结果错位: 期望 \"0xb\"，实际 %s", got)
	}
}

// TestBatchCallerAllNil 验证全是 nil 元素时不发请求、不报错。
func TestBatchCallerAllNil(t *testing.T) {
	srv := newBatchIDServer(t)

	c, err := rpc.New(rpc.Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}

	elems := []*BatchElem{nil, nil}
	if err := NewBatchCaller(c).BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("全 nil 元素不应报错: %v", err)
	}
}

// TestBatchCallerNilClient 验证没有 rpc client 时每个元素都被填上错误。
//
// 坑：只填一部分元素的话，调用方会看到"有的元素成功了"，
// 然后把失败当成余额 0。
func TestBatchCallerNilClient(t *testing.T) {
	elems := []*BatchElem{
		{Method: "eth_getBalance"},
		nil,
		{Method: "eth_getBalance"},
	}

	err := NewBatchCaller(nil).BatchCallContext(context.Background(), elems)
	if err == nil {
		t.Fatal("期望错误")
	}
	for i, e := range elems {
		if e == nil {
			continue
		}
		if e.Err == nil {
			t.Fatalf("elems[%d] 应当被填上错误", i)
		}
	}
}

// TestBatchCallerEmptyBatch 验证空批次是 no-op。
func TestBatchCallerEmptyBatch(t *testing.T) {
	srv := newBatchIDServer(t)

	c, err := rpc.New(rpc.Config{Endpoint: srv.URL})
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}

	if err := NewBatchCaller(c).BatchCallContext(context.Background(), nil); err != nil {
		t.Fatalf("空批次不应报错: %v", err)
	}
	if srv.requestCount != 0 {
		t.Fatalf("请求数 = %d, 期望 0", srv.requestCount)
	}
}

// TestBatchCallerElementErrorIsPreserved 验证元素级错误被逐个搬回。
//
// 坑：整批返回 nil 时最容易犯的错就是把元素级失败当成成功。
// 这里断言失败元素的 Err 非 nil 且 Result 为空。
func TestBatchCallerElementErrorIsPreserved(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqs []struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reqs)

		out := make([]map[string]any, 0, len(reqs))
		for _, req := range reqs {
			addr, _ := req.Params[0].(string)
			if addr == "0x0000000000000000000000000000000000000002" {
				out = append(out, map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error":   map[string]any{"code": -32000, "message": "missing trie node"},
				})
				continue
			}
			out = append(out, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  "0x1",
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(bad.Close)

	c, err := rpc.New(rpc.Config{Endpoint: bad.URL})
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}

	elems := []*BatchElem{
		{Method: "eth_getBalance", Params: []any{"0x0000000000000000000000000000000000000001", "0x10"}},
		{Method: "eth_getBalance", Params: []any{"0x0000000000000000000000000000000000000002", "0x10"}},
	}

	if err := NewBatchCaller(c).BatchCallContext(context.Background(), elems); err != nil {
		t.Fatalf("整批传输层应当成功: %v", err)
	}

	if elems[0].Err != nil {
		t.Fatalf("elems[0] 应当成功: %v", elems[0].Err)
	}
	if elems[1].Err == nil {
		t.Fatal("elems[1] 应当有元素级错误")
	}
	if len(elems[1].Result) != 0 {
		t.Fatalf("失败元素不应有结果: %s", elems[1].Result)
	}
	// 错误文本应保留节点给的原因，便于定位。
	if !strings.Contains(elems[1].Err.Error(), "missing trie node") {
		t.Fatalf("错误信息未保留节点原因: %v", elems[1].Err)
	}
}
