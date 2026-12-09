package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

// ============================================================
// 辅助：构造一个能返回 JSON-RPC 响应的测试服务器
// ============================================================

// jsonRPCServer 是可编排行为的 JSON-RPC 测试服务端。
type jsonRPCServer struct {
	*httptest.Server

	mu         sync.Mutex
	calls      int
	attempts   []int                                           // 记录每次请求的序号（从 1 开始）
	behaviours []func(attempt int, w http.ResponseWriter) bool // 返回 true 表示已处理
}

func newJSONRPCServer(t *testing.T, behaviours ...func(attempt int, w http.ResponseWriter) bool) *jsonRPCServer {
	t.Helper()
	s := &jsonRPCServer{behaviours: behaviours}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req rpcRequest
		_ = json.Unmarshal(body, &req)

		s.mu.Lock()
		s.calls++
		attempt := s.calls
		s.attempts = append(s.attempts, attempt)
		s.mu.Unlock()

		for _, b := range s.behaviours {
			if b(attempt, w) {
				return
			}
		}
		writeResult(w, "0x10")
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *jsonRPCServer) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func writeResult(w http.ResponseWriter, result string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":%q}`, result)))
}

func writeRPCError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":%q}}`, code, msg)))
}

// behave503 返回一个「前 n 次 503」的行为函数。
func behave503(n int) func(attempt int, w http.ResponseWriter) bool {
	return func(attempt int, w http.ResponseWriter) bool {
		if attempt <= n {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("upstream unavailable"))
			return true
		}
		return false
	}
}

// ============================================================
// 验收 1：前 2 次 503、第 3 次成功
// ============================================================

func TestCall_RetriesOn503_ThenSucceeds(t *testing.T) {
	srv := newJSONRPCServer(t, behave503(2))

	base := 50 * time.Millisecond
	client, err := New(Config{
		Endpoint:      srv.URL,
		BaseBackoff:   base,
		MaxBackoff:    2 * time.Second,
		MaxRetries:    3,
		Timeout:       2 * time.Second,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	start := time.Now()
	result, err := client.Call(ctx, "eth_blockNumber")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if string(result) != `"0x10"` {
		t.Fatalf("unexpected result: %s", result)
	}
	if got := srv.callCount(); got != 3 {
		t.Fatalf("want 3 attempts (2x503 then success), got %d", got)
	}

	// 退避区间：第一次退避 base+[0,base/2)，第二次 2*base+[0,base)。
	minWait := base + 2*base
	maxWait := (base + base/2) + (2*base + base)
	if elapsed < minWait {
		t.Fatalf("elapsed %v < min backoff %v (退避没生效?)", elapsed, minWait)
	}
	if elapsed > maxWait+500*time.Millisecond {
		t.Fatalf("elapsed %v > max backoff %v (退避过头?)", elapsed, maxWait)
	}
	t.Logf("elapsed=%v, attempts=%d", elapsed, srv.callCount())
}

// ============================================================
// 验收 2：并发 100 请求 + 极低限额，无超发、无丢失
// ============================================================

func TestCall_Concurrent_LimiterNeverBurstsPastLimit(t *testing.T) {
	var serverHits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&serverHits, 1)
		// 模拟节点处理耗时，让并发真正叠起来。
		time.Sleep(2 * time.Millisecond)
		writeResult(w, "0x1")
	}))
	defer srv.Close()

	const (
		rateLimit = rate.Limit(50) // 令牌/秒
		burst     = 1
		conc      = 100
	)

	client, err := New(Config{
		Endpoint:      srv.URL,
		GlobalRate:    rateLimit,
		GlobalBurst:   burst,
		EndpointRate:  rateLimit,
		EndpointBurst: burst,
		Timeout:       5 * time.Second,
		MaxRetries:    3,
		BaseBackoff:   10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	start := time.Now()
	var wg sync.WaitGroup
	errs := make([]error, conc)
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, errs[i] = client.Call(ctx, "eth_blockNumber")
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d failed (请求被永久丢弃): %v", i, err)
		}
	}

	hits := atomic.LoadInt64(&serverHits)
	if hits != conc {
		t.Fatalf("server hits = %d, want %d (每个请求都必须真正到达服务端)", hits, conc)
	}

	// 令牌桶最多放行 burst + rate*elapsed 个请求。
	allowed := float64(burst) + float64(rateLimit)*elapsed.Seconds() + 1 // +1 容忍取整误差
	if float64(hits) > allowed {
		t.Fatalf("超发：server hits=%d > allowed=%f (elapsed=%v)", hits, allowed, elapsed)
	}
	t.Logf("hits=%d elapsed=%v allowed=%.2f", hits, elapsed, allowed)
}

// ============================================================
// 验收 3：非白名单方法（eth_sendRawTransaction）遇超时不重试
// ============================================================

func TestCall_WriteMethodTimeout_DoesNotRetry(t *testing.T) {
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		time.Sleep(300 * time.Millisecond) // 超过客户端单次超时
		writeResult(w, "0xdead")
	}))
	defer srv.Close()

	client, err := New(Config{
		Endpoint:      srv.URL,
		Timeout:       50 * time.Millisecond,
		MaxRetries:    3,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	_, err = client.Call(ctx, "eth_sendRawTransaction", "0xdeadbeef")
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if got := atomic.LoadInt64(&hits); got != 1 {
		t.Fatalf("write method retried: hits=%d, want 1 (写方法不得自动重试)", got)
	}
}

func TestCall_ReadMethodTimeout_Retries(t *testing.T) {
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		time.Sleep(300 * time.Millisecond)
		writeResult(w, "0x1")
	}))
	defer srv.Close()

	client, err := New(Config{
		Endpoint:      srv.URL,
		Timeout:       50 * time.Millisecond,
		MaxRetries:    3,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, err = client.Call(context.Background(), "eth_blockNumber")
	if err == nil {
		t.Fatal("expected timeout error")
	}
	// 首次 + 3 次重试 = 4 次
	if got := atomic.LoadInt64(&hits); got != 4 {
		t.Fatalf("read method should retry up to MaxRetries: hits=%d, want 4", got)
	}
}

// ============================================================
// 其它重试判定
// ============================================================

func TestCall_429IsRetried(t *testing.T) {
	srv := newJSONRPCServer(t, func(attempt int, w http.ResponseWriter) bool {
		if attempt <= 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		return false
	})
	client, err := New(Config{
		Endpoint:      srv.URL,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := client.Call(context.Background(), "eth_blockNumber"); err != nil {
		t.Fatalf("Call: %v", err)
	}
	if got := srv.callCount(); got != 2 {
		t.Fatalf("429 should be retried once, hits=%d", got)
	}
}

func TestCall_500IsNotRetried(t *testing.T) {
	srv := newJSONRPCServer(t, func(attempt int, w http.ResponseWriter) bool {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	})
	client, err := New(Config{
		Endpoint:      srv.URL,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := client.Call(context.Background(), "eth_blockNumber"); err == nil {
		t.Fatal("expected error")
	}
	if got := srv.callCount(); got != 1 {
		t.Fatalf("500 must not be retried, hits=%d", got)
	}
}

func TestCall_JSONRPCError_IsNotRetried(t *testing.T) {
	srv := newJSONRPCServer(t, func(attempt int, w http.ResponseWriter) bool {
		writeRPCError(w, -32000, "execution reverted")
		return true
	})
	client, err := New(Config{
		Endpoint:      srv.URL,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := client.Call(context.Background(), "eth_call"); err == nil {
		t.Fatal("expected error")
	}
	if got := srv.callCount(); got != 1 {
		t.Fatalf("json-rpc business error must not be retried, hits=%d", got)
	}
}

// ============================================================
// ctx 取消
// ============================================================

func TestCall_ContextCanceled_NoRetry(t *testing.T) {
	srv := newJSONRPCServer(t, behave503(5))
	client, err := New(Config{
		Endpoint:      srv.URL,
		BaseBackoff:   200 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err = client.Call(ctx, "eth_blockNumber")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error after cancel")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	// 退避等待必须被 ctx 打断，而不是硬睡 200ms。
	if elapsed > 400*time.Millisecond {
		t.Fatalf("cancel did not interrupt backoff: elapsed=%v", elapsed)
	}
}

func TestCall_ContextDeadlineWhileWaitingForLimiter(t *testing.T) {
	srv := newJSONRPCServer(t)
	client, err := New(Config{
		Endpoint:      srv.URL,
		GlobalRate:    1,
		GlobalBurst:   1,
		EndpointRate:  1,
		EndpointBurst: 1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// 先占掉唯一的令牌。
	if err := client.GlobalLimiter().Wait(context.Background()); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = client.Call(ctx, "eth_blockNumber")
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if got := srv.callCount(); got != 0 {
		t.Fatalf("request should never reach server, hits=%d", got)
	}
}

// ============================================================
// 退避与抖动
// ============================================================

func TestBackoff_ExponentialWithJitter(t *testing.T) {
	// 注入确定性抖动，验证公式。
	client, err := New(Config{
		Endpoint:    "http://example.com",
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  10 * time.Second,
		Jitter:      func(max time.Duration) time.Duration { return max / 2 },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100*time.Millisecond + 25*time.Millisecond},
		{1, 200*time.Millisecond + 50*time.Millisecond},
		{2, 400*time.Millisecond + 100*time.Millisecond},
	}
	for _, tc := range cases {
		if got := client.backoff(tc.attempt); got != tc.want {
			t.Fatalf("attempt %d: backoff=%v, want %v", tc.attempt, got, tc.want)
		}
	}
}

func TestBackoff_JitterIsRandomAndBounded(t *testing.T) {
	client, err := New(Config{
		Endpoint:    "http://example.com",
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  10 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	seen := map[time.Duration]bool{}
	minD, maxD := time.Hour, time.Duration(0)
	for i := 0; i < 200; i++ {
		d := client.backoff(0)
		seen[d] = true
		if d < minD {
			minD = d
		}
		if d > maxD {
			maxD = d
		}
	}
	if len(seen) < 5 {
		t.Fatalf("jitter looks deterministic: %d distinct values", len(seen))
	}
	if minD < 100*time.Millisecond || maxD > 150*time.Millisecond {
		t.Fatalf("jitter out of range: min=%v max=%v", minD, maxD)
	}
}

func TestBackoff_CappedByMaxBackoff(t *testing.T) {
	client, err := New(Config{
		Endpoint:    "http://example.com",
		BaseBackoff: time.Second,
		MaxBackoff:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	d := client.backoff(10)
	if d > 2*time.Second+time.Second {
		t.Fatalf("backoff not capped: %v", d)
	}
}

// ============================================================
// 白名单
// ============================================================

func TestIsReadOnlyMethod(t *testing.T) {
	readOnly := []string{"eth_blockNumber", "eth_getBalance", "eth_call", "eth_getLogs", "eth_getTransactionReceipt"}
	for _, m := range readOnly {
		if !IsReadOnlyMethod(m) {
			t.Fatalf("%s should be read-only", m)
		}
	}
	write := []string{"eth_sendRawTransaction", "eth_sendTransaction", "eth_sign", "personal_sendTransaction"}
	for _, m := range write {
		if IsReadOnlyMethod(m) {
			t.Fatalf("%s must not be read-only", m)
		}
	}
}

// ============================================================
// 错误翻译
// ============================================================

func TestCall_503_TranslatedToNodeUnavailable(t *testing.T) {
	srv := newJSONRPCServer(t, func(attempt int, w http.ResponseWriter) bool {
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	})
	client, err := New(Config{
		Endpoint:      srv.URL,
		MaxRetries:    1,
		BaseBackoff:   10 * time.Millisecond,
		GlobalRate:    1000,
		GlobalBurst:   1000,
		EndpointRate:  1000,
		EndpointBurst: 1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Call(context.Background(), "eth_blockNumber")
	if err == nil {
		t.Fatal("expected error")
	}
	if !isRetryable(err, 503) {
		t.Fatalf("503 should map to retryable node-unavailable: %v", err)
	}
}

// ============================================================
// 两级限流
// ============================================================

func TestEndpointLimiter_IsPerEndpoint(t *testing.T) {
	client, err := New(Config{
		Endpoint:      "http://a.example.com",
		EndpointRate:  5,
		EndpointBurst: 5,
		GlobalRate:    100,
		GlobalBurst:   100,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	l1 := client.EndpointLimiter("http://a.example.com")
	l2 := client.EndpointLimiter("http://a.example.com")
	l3 := client.EndpointLimiter("http://b.example.com")
	if l1 != l2 {
		t.Fatal("same endpoint must share the same limiter")
	}
	if l1 == l3 {
		t.Fatal("different endpoints must have separate limiters")
	}
}

func TestParseEndpointKey(t *testing.T) {
	cases := map[string]string{
		"https://mainnet.infura.io/v3/abc": "https://mainnet.infura.io:443",
		"http://127.0.0.1:8545":            "http://127.0.0.1:8545",
		"https://eth.example.com/rpc":      "https://eth.example.com:443",
	}
	for in, want := range cases {
		if got := ParseEndpointKey(in); got != want {
			t.Fatalf("ParseEndpointKey(%q)=%q, want %q", in, got, want)
		}
	}
}

func TestNew_RequiresEndpoint(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("expected error for missing endpoint")
	}
}
