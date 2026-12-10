// 本文件是风控闸门（蓝图 T7.3）：出金请求在广播之前必须过这道闸。
//
// # 为什么必须在广播之前
//
// 上链之后没有刹车。交易一旦进 mempool，唯一的干预手段是同 nonce 的替换
// 交易（RBF），而替换本身也要花钱、也要抢时间，重组后还可能两条都落地。
// 所以风控是「发送前」的最后一道同步检查，而不是事后告警。
//
// # 规则模型
//
// 每个规则是一个独立函数：
//
//	type Rule interface {
//	    Name() string
//	    Evaluate(ctx, *Request, *State) Outcome
//	}
//
// Outcome 只有三种：通过、拦截、放行（并标注「我跳过了后面的规则」）。
// 优先级不是按数组顺序隐式决定的，而是显式排在 Rules 列表里：
//
//  1. deny_list   黑名单永远第一：命中即拒，白名单也不能覆盖
//  2. allow_list  白名单：命中即放行，跳过限额/频控
//  3. per_tx      单笔限额
//  4. daily       日累计限额
//  5. rate        频控（令牌桶）
//
// 这条顺序就是「白名单地址即使超限额也放行」的实现方式：
// allow_list 排在限额之前，并且返回 OutcomeAllow 让后面的规则不再执行。
// 如果顺序反了（限额在名单前），白名单用户会被限额拦住，而日志里
// 只会写「命中单笔限额」——这就是「规则优先级不定死」的典型事故。
//
// # 可解释性
//
// 每条 Decision 都带 HitRule + Reason，并且 Reason 里写清当时参数：
//
//	"single-tx limit: amount 2000000 > limit 1000000"
//
// 这样每一次拦截都能回答「命中哪条规则、当时参数是多少」，
// 不需要去翻当时的代码或数据库。
//
// # 先规则后模型
//
// 规则风控的每一条拦截都能被复述成一句话：「因为 X 超过 Y」。
// 值班的人能立刻判断这是误报还是真事，也能在事后调整阈值。
// 模型风控给的是一个分数，拦截时无法解释，误报时无法申诉，
// 调整时没有可调参数。顺序反了（先上模型）的后果是：
// 没有标注数据、没有基线、没有可解释的反馈回路，模型只能靠猜，
// 而运维在第一批误报之后就会关掉它。
package risk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"time"
)

// ============================================================
// 请求与状态
// ============================================================

// Request 是一次出金请求（风控看到的全部输入）。
type Request struct {
	// Account 是发起请求的账户（热钱包地址）。
	Account string
	// To 是收款地址。
	To string
	// Amount 是最小单位的金额（wei / 代币最小单位）。
	Amount *big.Int
	// Asset 是资产标识（原生币或代币合约）。
	Asset string
	// At 是请求时间（零值 = time.Now，注入便于日累计的测试）。
	At time.Time
	// RequestID 用于留痕与人工复核。
	RequestID string
}

// State 是一次判定需要的可读写状态。
//
// 日累计与频控要读写外部存储，所以规则拿到的是接口而不是快照值。
type State struct {
	// Daily 是日累计存储。
	Daily DailyStore
	// Limiter 是频控器。
	Limiter RateLimiter
	// Now 是时钟（测试可注入）。
	Now func() time.Time
	// Lists 是名单。
	Lists Lists
}

// Lists 是黑白名单。
type Lists struct {
	// Deny 中的地址一律拒绝。
	Deny []string
	// Allow 中的地址跳过限额与频控。
	Allow []string
}

// DailyStore 是日累计金额存储（Redis INCRBYFLOAT 或 PG）。
type DailyStore interface {
	// Add 累加并返回累加后的值。
	Add(ctx context.Context, key string, delta *big.Int, ttl time.Duration) (*big.Int, error)
	// Get 读取当前值（不存在返回 0）。
	Get(ctx context.Context, key string) (*big.Int, error)
}

// RateLimiter 是令牌桶频控。
type RateLimiter interface {
	// Allow 尝试取 n 个令牌；返回是否成功与剩余令牌数。
	Allow(ctx context.Context, key string, n int64) (ok bool, remaining int64, err error)
}

// ============================================================
// 判定结果
// ============================================================

// Verdict 是单条规则的结论。
type Verdict uint8

const (
	// VerdictPass 表示通过，继续执行下一条规则。
	VerdictPass Verdict = iota
	// VerdictDeny 表示拦截，立即结束。
	VerdictDeny
	// VerdictBypass 表示放行，并跳过后续规则（白名单用）。
	VerdictBypass
)

// Outcome 是一条规则的输出。
type Outcome struct {
	Verdict Verdict
	Reason  string
}

// Decision 是闸门的最终判定。
type Decision struct {
	// Allow 是否放行。
	Allow bool
	// HitRule 命中的规则名（放行时为空，除非是白名单放行）。
	HitRule string
	// Reason 人类可读的原因，含当时参数。
	Reason string
	// Skipped 是被跳过的规则名（白名单放行时非空）。
	Skipped []string
}

// String 便于日志。
func (d Decision) String() string {
	if d.Allow {
		return fmt.Sprintf("allow(hit=%q skipped=%v)", d.HitRule, d.Skipped)
	}
	return fmt.Sprintf("deny(rule=%s reason=%s)", d.HitRule, d.Reason)
}

// ============================================================
// 规则
// ============================================================

// Rule 是一条风控规则。
type Rule interface {
	Name() string
	Evaluate(ctx context.Context, req *Request, st *State) Outcome
}

// Config 是各规则的参数。
type Config struct {
	// PerTxLimit 单笔上限（nil = 不启用）。
	PerTxLimit *big.Int
	// DailyLimit 日累计上限（nil = 不启用）。
	DailyLimit *big.Int
	// RateBurst 令牌桶容量；RatePerSec 每秒补充速率（0 = 不启用）。
	RateBurst  int64
	RatePerSec float64
}

// Gate 是按固定优先级执行规则的闸门。
type Gate struct {
	rules []Rule
	// recorder 记录每一次判定（risk_events 表 + 结构化日志）。
	recorder Recorder
	logger   *slog.Logger
}

// NewGate 用配置构造默认规则链。
//
// 顺序即优先级，见文件头注释。
func NewGate(cfg Config, lists Lists, rec Recorder, logger *slog.Logger) *Gate {
	rules := []Rule{
		&denyListRule{set: newSet(lists.Deny)},
		&allowListRule{set: newSet(lists.Allow)},
	}
	if cfg.PerTxLimit != nil {
		rules = append(rules, &perTxRule{limit: cfg.PerTxLimit})
	}
	if cfg.DailyLimit != nil {
		rules = append(rules, &dailyRule{limit: cfg.DailyLimit})
	}
	if cfg.RateBurst > 0 && cfg.RatePerSec > 0 {
		rules = append(rules, &rateRule{burst: cfg.RateBurst, perSec: cfg.RatePerSec})
	}
	return &Gate{rules: rules, recorder: rec, logger: logger}
}

// RuleNames 返回规则链的名字（按优先级）。
func (g *Gate) RuleNames() []string {
	out := make([]string, len(g.rules))
	for i, r := range g.rules {
		out[i] = r.Name()
	}
	return out
}

// Check 依次执行规则并返回最终判定。
//
// 任何一条规则的基础设施（Redis / DB）出错时【拒绝】而不是放行：
// 风控失败必须是 closed 的，否则一次 Redis 抖动就等于关掉了风控。
func (g *Gate) Check(ctx context.Context, req *Request) (Decision, error) {
	if req == nil || req.Amount == nil {
		return Decision{}, errors.New("risk: request and amount are required")
	}
	st := &State{Now: time.Now}
	if s, ok := stateFromContext(ctx); ok {
		st = s
	}
	if st.Now == nil {
		st.Now = time.Now
	}

	d := Decision{Allow: true}
	for i, r := range g.rules {
		out := r.Evaluate(ctx, req, st)
		switch out.Verdict {
		case VerdictDeny:
			d = Decision{Allow: false, HitRule: r.Name(), Reason: out.Reason}
			g.record(ctx, req, d)
			return d, nil
		case VerdictBypass:
			d = Decision{Allow: true, HitRule: r.Name(), Reason: out.Reason}
			for _, later := range g.rules[i+1:] {
				d.Skipped = append(d.Skipped, later.Name())
			}
			g.record(ctx, req, d)
			return d, nil
		case VerdictPass:
			// 继续
		}
	}
	g.record(ctx, req, d)
	return d, nil
}

// record 写留痕：结构化日志 + 持久化（失败不影响判定结果，但要记日志）。
func (g *Gate) record(ctx context.Context, req *Request, d Decision) {
	if g.logger != nil {
		g.logger.InfoContext(ctx, "risk decision",
			"request_id", req.RequestID,
			"account", req.Account,
			"to", req.To,
			"asset", req.Asset,
			"amount", amountString(req.Amount),
			"allow", d.Allow,
			"hit_rule", d.HitRule,
			"reason", d.Reason,
		)
	}
	if g.recorder == nil {
		return
	}
	ev := Event{
		RequestID: req.RequestID,
		Account:   req.Account,
		To:        req.To,
		Asset:     req.Asset,
		Amount:    amountString(req.Amount),
		Allow:     d.Allow,
		HitRule:   d.HitRule,
		Reason:    d.Reason,
		At:        time.Now(),
	}
	if err := g.recorder.Record(ctx, ev); err != nil && g.logger != nil {
		g.logger.ErrorContext(ctx, "risk event not persisted", "request_id", req.RequestID, "err", err)
	}
}

// ============================================================
// 各规则实现
// ============================================================

type set map[string]struct{}

func newSet(list []string) set {
	s := make(set, len(list))
	for _, v := range list {
		s[v] = struct{}{}
	}
	return s
}

func (s set) has(addr string) bool {
	_, ok := s[addr]
	return ok
}

type denyListRule struct{ set set }

func (r *denyListRule) Name() string { return "deny_list" }
func (r *denyListRule) Evaluate(_ context.Context, req *Request, _ *State) Outcome {
	if r.set.has(req.To) {
		return Outcome{Verdict: VerdictDeny, Reason: "recipient " + req.To + " is in deny list"}
	}
	return Outcome{Verdict: VerdictPass}
}

type allowListRule struct{ set set }

func (r *allowListRule) Name() string { return "allow_list" }
func (r *allowListRule) Evaluate(_ context.Context, req *Request, _ *State) Outcome {
	if r.set.has(req.To) {
		return Outcome{Verdict: VerdictBypass, Reason: "recipient " + req.To + " is in allow list"}
	}
	return Outcome{Verdict: VerdictPass}
}

type perTxRule struct{ limit *big.Int }

func (r *perTxRule) Name() string { return "per_tx_limit" }
func (r *perTxRule) Evaluate(_ context.Context, req *Request, _ *State) Outcome {
	if req.Amount.Cmp(r.limit) > 0 {
		return Outcome{Verdict: VerdictDeny, Reason: fmt.Sprintf(
			"single-tx limit: amount %s > limit %s", req.Amount, r.limit)}
	}
	return Outcome{Verdict: VerdictPass}
}

type dailyRule struct{ limit *big.Int }

func (r *dailyRule) Name() string { return "daily_limit" }

// dailyTTL 是日累计键的过期时间：跨两天再多一点，避免零点边界丢账。
const dailyTTL = 48 * time.Hour

func (r *dailyRule) Evaluate(ctx context.Context, req *Request, st *State) Outcome {
	if st.Daily == nil {
		// 没配存储而规则被启用 = 配置错误。按 fail-closed 处理。
		return Outcome{Verdict: VerdictDeny, Reason: "daily limit enabled but no daily store configured"}
	}
	key := dailyKey(req, st.Now)
	// 先读：已超额时不必再累加（累加会把超额写得更深，也让审计数字失真）。
	cur, err := st.Daily.Get(ctx, key)
	if err != nil {
		return Outcome{Verdict: VerdictDeny, Reason: "daily store unavailable: " + err.Error()}
	}
	if cur != nil && cur.Cmp(r.limit) >= 0 {
		return Outcome{Verdict: VerdictDeny, Reason: fmt.Sprintf(
			"daily limit: used %s >= limit %s (key %s)", cur, r.limit, key)}
	}
	next, err := st.Daily.Add(ctx, key, req.Amount, dailyTTL)
	if err != nil {
		return Outcome{Verdict: VerdictDeny, Reason: "daily store unavailable: " + err.Error()}
	}
	if next.Cmp(r.limit) > 0 {
		return Outcome{Verdict: VerdictDeny, Reason: fmt.Sprintf(
			"daily limit: %s + %s = %s > limit %s (key %s)",
			cur, req.Amount, next, r.limit, key)}
	}
	return Outcome{Verdict: VerdictPass}
}

// dailyKey 是「账户 + 资产 + UTC 日期」。
//
// 用 UTC 而不是本地时区：服务器时区一变，同一天的钱会被记到两个键里。
func dailyKey(req *Request, now func() time.Time) string {
	return fmt.Sprintf("risk:daily:%s:%s:%s", req.Account, req.Asset, now().UTC().Format("2006-01-02"))
}

type rateRule struct {
	burst  int64
	perSec float64
}

func (r *rateRule) Name() string { return "rate_limit" }

func (r *rateRule) Evaluate(ctx context.Context, req *Request, st *State) Outcome {
	if st.Limiter == nil {
		return Outcome{Verdict: VerdictDeny, Reason: "rate limit enabled but no limiter configured"}
	}
	ok, remaining, err := st.Limiter.Allow(ctx, "risk:rate:"+req.Account, 1)
	if err != nil {
		return Outcome{Verdict: VerdictDeny, Reason: "rate limiter unavailable: " + err.Error()}
	}
	if !ok {
		return Outcome{Verdict: VerdictDeny, Reason: fmt.Sprintf(
			"rate limit: burst %d at %.0f/s exhausted (remaining %d)", r.burst, r.perSec, remaining)}
	}
	return Outcome{Verdict: VerdictPass}
}

// ============================================================
// 留痕
// ============================================================

// Event 是一条风控事件（对应 risk_events 表的一行）。
type Event struct {
	RequestID string
	Account   string
	To        string
	Asset     string
	Amount    string
	Allow     bool
	HitRule   string
	Reason    string
	At        time.Time
}

// Recorder 持久化风控事件。人工复核读取这些行。
type Recorder interface {
	Record(ctx context.Context, ev Event) error
}

// MemoryRecorder 是内存实现（测试 / 无数据库时）。
type MemoryRecorder struct {
	mu     sync.Mutex
	events []Event
}

// Record 实现 Recorder。
func (m *MemoryRecorder) Record(_ context.Context, ev Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
	return nil
}

// Events 返回事件副本。
func (m *MemoryRecorder) Events() []Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Event, len(m.events))
	copy(out, m.events)
	return out
}

// JSONRecorder 把事件写成 JSON 行到 writer（本地留痕 / 审计管道）。
type JSONRecorder struct {
	mu sync.Mutex
	w  interface{ Write([]byte) (int, error) }
}

// NewJSONRecorder 构造 JSONRecorder。
func NewJSONRecorder(w interface{ Write([]byte) (int, error) }) *JSONRecorder {
	return &JSONRecorder{w: w}
}

// Record 实现 Recorder。
func (r *JSONRecorder) Record(_ context.Context, ev Event) error {
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err = r.w.Write(append(b, '\n'))
	return err
}

// ============================================================
// context 注入
// ============================================================

type stateKey struct{}

// WithState 把 State 注入 context（测试与业务层传存储用）。
func WithState(ctx context.Context, st *State) context.Context {
	return context.WithValue(ctx, stateKey{}, st)
}

func stateFromContext(ctx context.Context) (*State, bool) {
	st, ok := ctx.Value(stateKey{}).(*State)
	return st, ok
}

func amountString(v *big.Int) string {
	if v == nil {
		return "0"
	}
	return v.String()
}
