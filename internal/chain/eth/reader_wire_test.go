// 本文件是 eth 包的「线缆格式」测试。
//
// # 为什么单独一个文件
//
// reader_test.go 用 fake Caller 断言的是【语义】：
// 块高参数是不是同一个值、code 是不是空、错误分型对不对。
//
// 但语义对了不代表线上能跑通 —— 真实节点只接受严格的 JSON-RPC：
//
//   - 数量必须是十六进制 quantity 字符串（"0x10"），不是十进制、不是 JSON 数字
//   - 块高参数必须是 "0x..." 形式的数量，不是 "latest"
//   - result 里数量仍然是带引号的字符串
//
// 这类问题不会 panic，只会静默返回 null 或被节点拒绝 ——
// 所以值得用一个 httptest 假节点把真实报文走一遍。
package eth

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/rpc"
)

// wireRequest 是我们期望发出的 JSON-RPC 请求。
type wireRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

// wireServer 是记录请求并按方法返回固定 result 的假节点。
type wireServer struct {
	*httptest.Server

	mu    sync.Mutex
	reqs  []wireRequest
	reply map[string]any
}

func newWireServer(t *testing.T, reply map[string]any) *wireServer {
	t.Helper()
	s := &wireServer{reply: reply}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req wireRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.reqs = append(s.reqs, req)
		result, ok := s.reply[req.Method]
		s.mu.Unlock()
		if !ok {
			result = "0x0"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  result,
		})
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *wireServer) requests() []wireRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]wireRequest, len(s.reqs))
	copy(out, s.reqs)
	return out
}

// newTestReader 用真实的 internal/rpc.Client 构造一个 Reader。
//
// 这一步很关键：它把 T3.1 的限流/退避/错误翻译也接上了，
// 因此这条测试覆盖的是"从配置到链上读数"的完整路径。
func newTestReader(t *testing.T, endpoint string) *Reader {
	t.Helper()
	c, err := rpc.New(rpc.Config{Endpoint: endpoint})
	if err != nil {
		t.Fatalf("创建 rpc client 失败: %v", err)
	}
	return NewReader(c)
}

// TestWireFormatBlockNumberIsHexQuantity 验证 eth_blockNumber 的报文格式。
func TestWireFormatBlockNumberIsHexQuantity(t *testing.T) {
	srv := newWireServer(t, map[string]any{
		"eth_blockNumber": "0x1b207",
	})
	r := newTestReader(t, srv.URL)

	got, err := r.BlockNumber(context.Background())
	if err != nil {
		t.Fatalf("BlockNumber 失败: %v", err)
	}
	if got != 0x1b207 {
		t.Fatalf("块高 = %d, 期望 %d", got, 0x1b207)
	}

	reqs := srv.requests()
	if len(reqs) != 1 {
		t.Fatalf("期望 1 个请求, 实际 %d 个", len(reqs))
	}
	if reqs[0].JSONRPC != "2.0" {
		t.Fatalf("jsonrpc = %q, 期望 \"2.0\"", reqs[0].JSONRPC)
	}
	if reqs[0].Method != "eth_blockNumber" {
		t.Fatalf("method = %q", reqs[0].Method)
	}
}

// TestWireFormatStateQueryCarriesExplicitBlock 验证状态查询在真实报文中
// 带的是十六进制块高，且绝不含 "latest"。
//
// 这是把「nil 表示最新」的坑挡在协议层之外的最后一道闸：
// 报文里只要出现 latest，就说明有人在实现里偷懒。
func TestWireFormatStateQueryCarriesExplicitBlock(t *testing.T) {
	srv := newWireServer(t, map[string]any{
		"eth_blockNumber":         "0x64",
		"eth_getBalance":          "0xde0b6b3a7640000",
		"eth_getCode":             "0x",
		"eth_getTransactionCount": "0x7",
	})
	r := newTestReader(t, srv.URL)
	ctx := context.Background()

	snap, err := r.LatestSnapshot(ctx)
	if err != nil {
		t.Fatalf("LatestSnapshot 失败: %v", err)
	}
	if snap.Height() != 100 {
		t.Fatalf("快照块高 = %d, 期望 100", snap.Height())
	}

	addr := chain.NormalizeAddress(addrA)
	if _, err := snap.BalanceAt(ctx, addr); err != nil {
		t.Fatalf("BalanceAt 失败: %v", err)
	}
	if _, err := snap.CodeAt(ctx, addr); err != nil {
		t.Fatalf("CodeAt 失败: %v", err)
	}
	if _, err := snap.NonceAt(ctx, addr); err != nil {
		t.Fatalf("NonceAt 失败: %v", err)
	}

	// 逐条检查报文。
	for _, req := range srv.requests() {
		switch req.Method {
		case "eth_getBalance", "eth_getCode", "eth_getTransactionCount":
			if len(req.Params) != 2 {
				t.Fatalf("%s 参数个数 = %d, 期望 2 (地址, 块高)", req.Method, len(req.Params))
			}
			tag, ok := req.Params[1].(string)
			if !ok {
				t.Fatalf("%s 的块高参数不是字符串: %#v", req.Method, req.Params[1])
			}
			if tag != "0x64" {
				t.Fatalf("%s 的块高 = %q, 期望 \"0x64\"", req.Method, tag)
			}
			if strings.Contains(strings.ToLower(tag), "latest") {
				t.Fatalf("%s 使用了 latest", req.Method)
			}
			// 地址参数必须是 0x 开头的 40 位十六进制。
			addrParam, ok := req.Params[0].(string)
			if !ok || len(addrParam) != 42 {
				t.Fatalf("%s 的地址参数异常: %#v", req.Method, req.Params[0])
			}
		}
	}
}

// TestWireFormatBalanceDecodesQuantityString 验证 result 是带引号的
// 十六进制字符串时能被正确解码。
//
// 真实节点返回的正是这种形式；如果解码器把它当成 JSON 数字，
// 这里会失败。
func TestWireFormatBalanceDecodesQuantityString(t *testing.T) {
	srv := newWireServer(t, map[string]any{
		"eth_getBalance": "0xde0b6b3a7640000",
	})
	r := newTestReader(t, srv.URL)

	bal, err := r.BalanceAt(context.Background(), chain.NormalizeAddress(addrA), 100)
	if err != nil {
		t.Fatalf("BalanceAt 失败: %v", err)
	}
	want := "1000000000000000000"
	if bal.String() != want {
		t.Fatalf("余额 = %s, 期望 %s", bal, want)
	}
}

// TestWireFormatPendingNonceUsesPendingTag 验证 pending 标签在报文里正确。
func TestWireFormatPendingNonceUsesPendingTag(t *testing.T) {
	srv := newWireServer(t, map[string]any{
		"eth_getTransactionCount": "0x9",
	})
	r := newTestReader(t, srv.URL)

	n, err := r.PendingNonceAt(context.Background(), chain.NormalizeAddress(addrA))
	if err != nil {
		t.Fatalf("PendingNonceAt 失败: %v", err)
	}
	if n != 9 {
		t.Fatalf("nonce = %d, 期望 9", n)
	}

	reqs := srv.requests()
	if len(reqs) != 1 {
		t.Fatalf("期望 1 个请求, 实际 %d 个", len(reqs))
	}
	if got := reqs[0].Params[1]; got != "pending" {
		t.Fatalf("块高参数 = %#v, 期望 \"pending\"", got)
	}
}

// TestWireFormatPrunedStateBecomesStateUnavailable 验证节点说"状态缺失"时，
// 上层拿到的是可判定的领域错误。
//
// 这条走的是完整链路：rpc 层翻译 → eth 层保持 → 调用方 errors.Is 判定。
func TestWireFormatPrunedStateBecomesStateUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"error": map[string]any{
				"code":    -32000,
				"message": "missing trie node",
			},
		})
	}))
	t.Cleanup(srv.Close)

	r := newTestReader(t, srv.URL)
	_, err := r.BalanceAt(context.Background(), chain.NormalizeAddress(addrA), 100)
	if err == nil {
		t.Fatal("期望错误")
	}
	kind, ok := apperr.KindOf(err)
	if !ok || kind != apperr.KindStateUnavailable {
		t.Fatalf("分型 = %v (ok=%v), 期望 KindStateUnavailable: %v", kind, ok, err)
	}
	if apperr.IsRetryable(err) {
		t.Fatal("历史状态缺失不应可重试")
	}
}
