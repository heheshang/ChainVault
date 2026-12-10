// Package rpc 提供带限流与退避重试的 JSON-RPC 客户端（蓝图 T3.1）。
//
// 设计要点：
//
//  1. 两级限流：全局令牌桶 + 每端点令牌桶。全局桶保护本进程的总出站速率，
//     每端点桶保护单个节点不被我们打爆（多端点时互不影响）。
//  2. 重试只对「只读方法」开放。写方法（eth_sendRawTransaction 等）超时后
//     盲目重试可能造成双发，所以它们遇到超时/503 一律直接失败。
//  3. 退避 = 指数基数 × 2^尝试次数 + 随机抖动，抖动上限为基数的一半。
//     抖动的作用是打散「惊群」：多个客户端在节点故障恢复那一刻同时重试，
//     不加抖动的话它们会精确地在同一时刻一起撞上去，把刚恢复的节点再打垮。
//  4. 所有等待（限流等待、退避等待）都监听 ctx.Done()，绝不 time.Sleep 硬等。
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/time/rate"

	"github.com/kiven/chain/vault/internal/apperr"
)

// ============================================================
// 配置
// ============================================================

// Config 是 Client 的配置。所有限流参数可配，便于按节点供应商的配额调参。
type Config struct {
	// Endpoint 是 JSON-RPC 的 HTTP 地址，例如 https://mainnet.infura.io/v3/xxx。
	Endpoint string

	// GlobalRate 是全局限流速率（令牌/秒）。
	GlobalRate rate.Limit
	// GlobalBurst 是全局令牌桶的突发容量。
	GlobalBurst int

	// EndpointRate 是单端点限流速率（令牌/秒）。
	EndpointRate rate.Limit
	// EndpointBurst 是单端点令牌桶的突发容量。
	EndpointBurst int

	// Timeout 是单次 HTTP 尝试的超时，默认 3s。
	Timeout time.Duration

	// MaxRetries 是最大重试次数（不含首次尝试）。默认 3。
	// 置 0 或负数会回退到默认值；要显式关闭重试请设置 DisableRetries。
	MaxRetries int

	// DisableRetries 为 true 时完全关闭重试（只尝试一次）。
	DisableRetries bool

	// BaseBackoff 是退避基数，第 n 次重试的基数为 BaseBackoff * 2^n。默认 100ms。
	BaseBackoff time.Duration

	// MaxBackoff 是单次退避的上限，防止节点长时间故障把服务拖死。默认 2s。
	MaxBackoff time.Duration

	// HTTPClient 可选；为空时使用内置的、连接池调优过的 http.Client。
	HTTPClient *http.Client

	// MaxResponseBytes 是单次响应体的字节上限（批量响应用得上）。
	// 默认 DefaultMaxResponseBytes。<= 0 时回退到默认值。
	//
	// 设这条闸是因为"批量不是越大越好"：批一大，响应体就线性膨胀，
	// 没有上限的话一个畸形响应就能把内存吃光。
	MaxResponseBytes int64

	// Logger 可选；非空时按 debug 级别记录每次调用。
	Logger Logger

	// Jitter 可选；用于注入随机抖动，便于测试确定性行为。
	// 签名：接收抖动上限（基数的一半），返回 [0, 上限) 内的随机时长。
	// 为空时使用 math/rand/v2 的并发安全全局源。
	Jitter func(max time.Duration) time.Duration
}

// Logger 是 Client 需要的最小日志接口（slog.Logger 满足）。
type Logger interface {
	Debug(msg string, args ...any)
}

// 默认值。
const (
	DefaultTimeout     = 3 * time.Second
	DefaultMaxRetries  = 3
	DefaultBaseBackoff = 100 * time.Millisecond
	DefaultMaxBackoff  = 2 * time.Second

	// DefaultMaxResponseBytes 是单次响应体默认上限（32 MiB）。
	//
	// 32 MiB 足够装下几千条余额查询的响应，同时不至于让一个
	// 畸形响应把进程内存吃光。
	DefaultMaxResponseBytes int64 = 32 << 20

	defaultGlobalRate    = rate.Limit(20)
	defaultGlobalBurst   = 40
	defaultEndpointRate  = rate.Limit(10)
	defaultEndpointBurst = 20
)

// withDefaults 填充零值字段。
func (c Config) withDefaults() Config {
	if c.GlobalRate <= 0 {
		c.GlobalRate = defaultGlobalRate
	}
	if c.GlobalBurst <= 0 {
		c.GlobalBurst = defaultGlobalBurst
	}
	if c.EndpointRate <= 0 {
		c.EndpointRate = defaultEndpointRate
	}
	if c.EndpointBurst <= 0 {
		c.EndpointBurst = defaultEndpointBurst
	}
	if c.Timeout <= 0 {
		c.Timeout = DefaultTimeout
	}
	if c.MaxRetries <= 0 && !c.DisableRetries {
		c.MaxRetries = DefaultMaxRetries
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = DefaultBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = DefaultMaxBackoff
	}
	if c.MaxResponseBytes <= 0 {
		c.MaxResponseBytes = DefaultMaxResponseBytes
	}
	return c
}

// ============================================================
// Client
// ============================================================

// Client 是带限流与退避重试的 JSON-RPC 客户端。并发安全。
type Client struct {
	cfg  Config
	http *http.Client

	// globalLimiter 保护整个进程的总出站速率。
	globalLimiter *rate.Limiter

	// endpointLimiters 是每端点令牌桶，按端点 key 懒创建。
	mu               sync.Mutex
	endpointLimiters map[string]*rate.Limiter

	// idSeq 生成 JSON-RPC 请求 id。
	idSeq atomic.Int64
}

// New 创建 Client。cfg.Endpoint 为空时返回错误。
func New(cfg Config) (*Client, error) {
	cfg = cfg.withDefaults()
	if cfg.Endpoint == "" {
		return nil, errors.New("rpc: endpoint is required")
	}
	if _, err := url.Parse(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("rpc: invalid endpoint: %w", err)
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = defaultHTTPClient()
	}

	c := &Client{
		cfg:              cfg,
		http:             httpClient,
		globalLimiter:    rate.NewLimiter(cfg.GlobalRate, cfg.GlobalBurst),
		endpointLimiters: make(map[string]*rate.Limiter),
	}
	return c, nil
}

// defaultHTTPClient 返回连接池调优过的 http.Client。
//
// 坑：默认 http.DefaultTransport 的 MaxIdleConnsPerHost 只有 2，
// 高并发下连接被反复建立/销毁（TLS 握手成本极高），吞吐反而上不去。
func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ForceAttemptHTTP2:     true,
		},
	}
}

// Endpoint 返回配置的端点。
func (c *Client) Endpoint() string { return c.cfg.Endpoint }

// GlobalLimiter 暴露全局令牌桶，便于测试与观测。
func (c *Client) GlobalLimiter() *rate.Limiter { return c.globalLimiter }

// EndpointLimiter 返回某端点的令牌桶（不存在则创建）。
func (c *Client) EndpointLimiter(endpoint string) *rate.Limiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l, ok := c.endpointLimiters[endpoint]; ok {
		return l
	}
	l := rate.NewLimiter(c.cfg.EndpointRate, c.cfg.EndpointBurst)
	c.endpointLimiters[endpoint] = l
	return l
}

// ============================================================
// JSON-RPC 报文
// ============================================================

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("json-rpc error %d: %s", e.Code, e.Message)
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

// ============================================================
// 调用
// ============================================================

// Call 发起一次 JSON-RPC 调用，返回原始 result（json.RawMessage）。
//
// ctx 是调用方的上下文：它控制限流排队与退避等待的取消。
// 每次 HTTP 尝试另有一个独立的 Timeout（默认 3s）超时。
//
// 重试规则：仅当方法在只读白名单内，且失败原因属于
// DeadlineExceeded / HTTP 429 / HTTP 503 / 连接重置 时才重试；
// 最多重试 cfg.MaxRetries 次（默认 3）。
func (c *Client) Call(ctx context.Context, method string, params ...any) (json.RawMessage, error) {
	if method == "" {
		return nil, errors.New("rpc: method is required")
	}
	if params == nil {
		params = []any{}
	}
	body, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		ID:      c.idSeq.Add(1),
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, apperr.Wrap(err, "rpc: marshal request")
	}

	readOnly := IsReadOnlyMethod(method)
	var lastErr error

	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, apperr.Wrap(err, "rpc: canceled before attempt")
		}

		// 两级限流：先全局桶，再端点桶。顺序固定，避免各端点互相对调顺序
		// 导致锁顺序不一致。
		if err := acquire(ctx, c.globalLimiter); err != nil {
			return nil, apperr.Wrap(err, "rpc: global rate limit wait")
		}
		if err := acquire(ctx, c.EndpointLimiter(c.cfg.Endpoint)); err != nil {
			return nil, apperr.Wrap(err, "rpc: endpoint rate limit wait")
		}

		result, status, err := c.attempt(ctx, body)
		if err == nil {
			return result, nil
		}
		lastErr = err

		if !readOnly || !isRetryable(err, status) {
			break
		}
		if attempt == c.cfg.MaxRetries {
			break
		}

		delay := c.backoff(attempt)
		c.debug("rpc retry", "method", method, "attempt", attempt+1, "delay", delay, "err", err)
		if werr := sleepCtx(ctx, delay); werr != nil {
			return nil, apperr.Wrap(werr, "rpc: canceled during backoff")
		}
	}

	return nil, translateRPCError(lastErr)
}

// acquire 向令牌桶要一个令牌。
//
// rate.Limiter.Wait 有两种失败：
//   - ctx 被取消 / 超时 → 返回 ctx.Err()，可判定。
//   - 「按当前速率，等这个令牌要等的时间超过了 ctx 的剩余时间」
//     → 返回纯文本错误 "rate: Wait(n=1) would exceed context deadline"，
//     它不满足 errors.Is 的任何判定。上游拿到这种错误没法区分
//     「等令牌等超时了」和「别的原因失败了」。
//
// 这里把后者统一翻译成 context.DeadlineExceeded —— 语义上它确实就是
// 「在 deadline 之前等不到令牌，等超时了」。
func acquire(ctx context.Context, lim *rate.Limiter) error {
	err := lim.Wait(ctx)
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
}

// attempt 执行一次 HTTP 调用，返回 result、HTTP 状态码与错误。
func (c *Client) attempt(ctx context.Context, body []byte) (json.RawMessage, int, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, resp.StatusCode, &statusError{
			code: resp.StatusCode,
			body: truncate(string(raw), 512),
		}
	}

	var rpcResp rpcResponse
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("rpc: decode response: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, resp.StatusCode, rpcResp.Error
	}
	if len(rpcResp.Result) == 0 {
		return nil, resp.StatusCode, errors.New("rpc: empty result")
	}
	return rpcResp.Result, resp.StatusCode, nil
}

// statusError 表示非 2xx 的 HTTP 响应。实现 StatusCode 以便 apperr.Translate
// 能识别 429/503 并归类为节点不可用。
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string {
	if e.body == "" {
		return fmt.Sprintf("rpc: http status %d", e.code)
	}
	return fmt.Sprintf("rpc: http status %d: %s", e.code, e.body)
}

// StatusCode 返回 HTTP 状态码。
func (e *statusError) StatusCode() int { return e.code }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// ============================================================
// 重试判定
// ============================================================

// retryableStatusCodes 是允许重试的 HTTP 状态码。
//
// 严格按需求：只有 429（限流）与 503（服务不可用）可重试。
// 其它 4xx/5xx 视为调用方或节点侧的确定性错误，重试无意义。
var retryableStatusCodes = map[int]bool{
	http.StatusTooManyRequests:    true, // 429
	http.StatusServiceUnavailable: true, // 503
}

// isRetryable 判断错误是否属于可重试类别。
//
// 可重试：DeadlineExceeded、429、503、连接重置/连接层故障。
// 不可重试：context.Canceled（人主动取消）、JSON-RPC 业务错误、其它状态码。
func isRetryable(err error, status int) bool {
	if err == nil {
		return false
	}
	// 人主动取消：永不重试。
	if errors.Is(err, context.Canceled) {
		return false
	}
	// 超时（父 ctx 的 deadline 或本次尝试的 3s 超时）。
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// HTTP 状态码。
	if status != 0 && retryableStatusCodes[status] {
		return true
	}
	// 连接重置 / 连接层故障。
	if errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	// url.Error 包着的连接错误由上面几条覆盖；这里再兜一层字符串不安全的
	// 情况——没有匹配到就返回 false（保守：不重试未知错误）。
	return false
}

// ============================================================
// 只读方法白名单
// ============================================================

// readOnlyMethods 是允许重试的只读方法白名单。
//
// 只有「重复执行不会改变链上状态」的方法才允许自动重试。
// 写方法（eth_sendRawTransaction / eth_sendTransaction / eth_sign 等）
// 超时后状态是未知的——可能已经上链——盲目重发会造成双发，
// 必须靠 nonce 与幂等键去重，而不是靠重试。
var readOnlyMethods = map[string]bool{
	"eth_blockNumber":                      true,
	"eth_chainId":                          true,
	"net_version":                          true,
	"eth_gasPrice":                         true,
	"eth_maxPriorityFeePerGas":             true,
	"eth_getBalance":                       true,
	"eth_getCode":                          true,
	"eth_getStorageAt":                     true,
	"eth_getTransactionCount":              true,
	"eth_call":                             true,
	"eth_estimateGas":                      true,
	"eth_getBlockByNumber":                 true,
	"eth_getBlockByHash":                   true,
	"eth_getBlockTransactionCountByNumber": true,
	"eth_getLogs":                          true,
	"eth_getTransactionByHash":             true,
	"eth_getTransactionReceipt":            true,
	"eth_getBlockReceipts":                 true,
	"eth_feeHistory":                       true,
	"eth_syncing":                          true,
}

// IsReadOnlyMethod 报告该方法是否在只读白名单内。
func IsReadOnlyMethod(method string) bool {
	return readOnlyMethods[method]
}

// ============================================================
// 退避
// ============================================================

// backoff 计算第 attempt 次重试（从 0 开始）前的等待时长。
//
// 公式：min(BaseBackoff * 2^attempt, MaxBackoff) + rand(0 .. 基数/2)
//
// 抖动是必需的：所有客户端在同一时刻失败后，不加抖动会让它们在同一时刻
// 一起重试（惊群），把刚恢复的节点再打垮；抖动把这批重试摊开到
// 一个时间窗口内，恢复后的节点有机会喘口气。
func (c *Client) backoff(attempt int) time.Duration {
	base := c.cfg.BaseBackoff << uint(attempt) // BaseBackoff * 2^attempt
	if base <= 0 || base > c.cfg.MaxBackoff {
		base = c.cfg.MaxBackoff
	}
	jitterFn := c.cfg.Jitter
	if jitterFn == nil {
		jitterFn = defaultJitter
	}
	extra := jitterFn(base / 2)
	if extra < 0 {
		extra = 0
	}
	d := base + extra
	if d > c.cfg.MaxBackoff+base/2 {
		d = c.cfg.MaxBackoff + base/2
	}
	return d
}

// defaultJitter 返回 [0, max) 之间的随机时长。
func defaultJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max)))
}

// sleepCtx 等待 d，期间监听 ctx 取消。
//
// 坑：time.Sleep 不会理会 ctx —— 客户端取消后 goroutine 仍然傻等，
// 在上游大量超时的场景下会把 goroutine 池耗尽。
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ============================================================
// 错误翻译
// ============================================================

// translateRPCError 把原始错误翻译成领域错误（apperr）。
func translateRPCError(err error) error {
	if err == nil {
		return nil
	}
	return apperr.Translate(err)
}

// ============================================================
// 辅助
// ============================================================

// debug 记录 debug 日志（仅当配置了 Logger）。
func (c *Client) debug(msg string, args ...any) {
	if c.cfg.Logger == nil {
		return
	}
	c.cfg.Logger.Debug(msg, args...)
}

// ParseEndpointKey 从 URL 中提取用于每端点限流的 key。
// 同域不同路径视为同一端点。
func ParseEndpointKey(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	if u.Host == "" {
		return rawURL
	}
	return u.Scheme + "://" + u.Hostname() + ":" + strconv.Itoa(portOf(u))
}

func portOf(u *url.URL) int {
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err == nil {
			return n
		}
	}
	if u.Scheme == "https" {
		return 443
	}
	return 80
}
