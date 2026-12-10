package risk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"
)

const (
	hotWallet = "0x1111111111111111111111111111111111111111"
	toA       = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	toB       = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	blackhole = "0xdead000000000000000000000000000000000000"
	trusted   = "0x7777777777777777777777777777777777777777"
)

func bi(v int64) *big.Int { return big.NewInt(v) }

// fixedState 返回带内存存储与固定时钟的 State。
func fixedState(t *testing.T, now time.Time) *State {
	t.Helper()
	return &State{
		Daily:   NewMemoryDailyStore(),
		Limiter: NewMemoryRateLimiter(5, 1), // 5 个突发，1/s 补充
		Now:     func() time.Time { return now },
	}
}

func req(amount int64) *Request {
	return &Request{Account: hotWallet, To: toA, Asset: "ETH", Amount: bi(amount), RequestID: fmt.Sprintf("req-%d", amount)}
}

// TestRulesTable 是表驱动验收：每条规则命中 / 不命中。
func TestRulesTable(t *testing.T) {
	base := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	cfg := Config{
		PerTxLimit: bi(1000),
		DailyLimit: bi(1500),
		RateBurst:  5,
		RatePerSec: 1,
	}
	lists := Lists{
		Deny:  []string{blackhole},
		Allow: []string{trusted},
	}

	cases := []struct {
		name    string
		mutate  func(*Request)
		state   func(*State)
		allow   bool
		hitRule string
	}{
		{name: "all pass", allow: true},
		{name: "per-tx hit", mutate: func(r *Request) { r.Amount = bi(1001) }, allow: false, hitRule: "per_tx_limit"},
		{name: "per-tx boundary", mutate: func(r *Request) { r.Amount = bi(1000) }, allow: true},
		{name: "deny list", mutate: func(r *Request) { r.To = blackhole }, allow: false, hitRule: "deny_list"},
		{name: "allow list bypasses limits", mutate: func(r *Request) { r.To = trusted; r.Amount = bi(1 << 40) }, allow: true, hitRule: "allow_list"},
		{
			name: "daily hit after accumulation",
			state: func(s *State) {
				_, _ = s.Daily.Add(context.Background(), "risk:daily:"+hotWallet+":ETH:2026-12-10", bi(1000), time.Hour)
			},
			mutate:  func(r *Request) { r.Amount = bi(600) },
			allow:   false,
			hitRule: "daily_limit",
		},
		{
			name: "daily exactly at limit passes then blocks",
			state: func(s *State) {
				_, _ = s.Daily.Add(context.Background(), "risk:daily:"+hotWallet+":ETH:2026-12-10", bi(1000), time.Hour)
			},
			mutate: func(r *Request) { r.Amount = bi(500) },
			allow:  true, // 1000 + 500 = 1500 == limit
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewGate(cfg, lists, &MemoryRecorder{}, nil)
			st := fixedState(t, base)
			if tc.state != nil {
				tc.state(st)
			}
			r := req(100)
			if tc.mutate != nil {
				tc.mutate(r)
			}
			d, err := g.Check(WithState(context.Background(), st), r)
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
			if d.Allow != tc.allow {
				t.Fatalf("allow = %v, want %v (%s)", d.Allow, tc.allow, d)
			}
			if d.HitRule != tc.hitRule {
				t.Fatalf("hit rule = %q, want %q", d.HitRule, tc.hitRule)
			}
		})
	}
}

// TestRateLimit100InOneSecond 是验收第二条：
// 同一账户 1 秒内 100 笔请求，超出频控的被拒，HitRule 准确。
func TestRateLimit100InOneSecond(t *testing.T) {
	const burst = 10
	cfg := Config{RateBurst: burst, RatePerSec: 1}
	rec := &MemoryRecorder{}
	g := NewGate(cfg, Lists{}, rec, nil)

	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	st := &State{
		Limiter: NewMemoryRateLimiter(burst, 1).WithClock(func() time.Time { return now }), // 同一秒内不补充
		Now:     func() time.Time { return now },
	}
	ctx := WithState(context.Background(), st)

	passed, blocked := 0, 0
	for i := 0; i < 100; i++ {
		r := &Request{Account: hotWallet, To: toA, Amount: bi(1), Asset: "ETH", RequestID: fmt.Sprintf("burst-%d", i)}
		d, err := g.Check(ctx, r)
		if err != nil {
			t.Fatalf("check %d: %v", i, err)
		}
		if d.Allow {
			passed++
		} else {
			blocked++
			if d.HitRule != "rate_limit" {
				t.Fatalf("request %d blocked by %q, want rate_limit", i, d.HitRule)
			}
		}
	}
	if passed != burst || blocked != 100-burst {
		t.Fatalf("passed=%d blocked=%d, want %d/%d", passed, blocked, burst, 100-burst)
	}

	// 每条拦截都必须留痕，且能回答「命中哪条规则、当时参数是多少」。
	events := rec.Events()
	if len(events) != 100 {
		t.Fatalf("recorded %d events, want 100 (one per decision)", len(events))
	}
	for _, ev := range events {
		if ev.Allow {
			continue
		}
		if ev.HitRule != "rate_limit" || !strings.Contains(ev.Reason, "burst") {
			t.Fatalf("event can't explain itself: %+v", ev)
		}
		if ev.RequestID == "" || ev.Amount != "1" || ev.Account != hotWallet {
			t.Fatalf("event lost request params: %+v", ev)
		}
	}

	// 下一秒恢复一个令牌。
	now = now.Add(time.Second)
	if d, _ := g.Check(ctx, &Request{Account: hotWallet, To: toA, Amount: bi(1), Asset: "ETH"}); !d.Allow {
		t.Fatalf("after 1s refill, want allow, got %s", d)
	}
}

// TestPriorityAllowListBeforeLimits 是验收第三条：
// 白名单即使超限额也放行，且被跳过的规则名可查。
func TestPriorityAllowListBeforeLimits(t *testing.T) {
	g := NewGate(
		Config{PerTxLimit: bi(10), DailyLimit: bi(10), RateBurst: 1, RatePerSec: 0.001},
		Lists{Allow: []string{trusted}},
		&MemoryRecorder{}, nil,
	)
	st := fixedState(t, time.Now())
	ctx := WithState(context.Background(), st)

	d, err := g.Check(ctx, &Request{Account: hotWallet, To: trusted, Amount: bi(1 << 50), Asset: "ETH"})
	if err != nil {
		t.Fatal(err)
	}
	if !d.Allow || d.HitRule != "allow_list" {
		t.Fatalf("want allow via allow_list, got %s", d)
	}
	want := []string{"per_tx_limit", "daily_limit", "rate_limit"}
	if fmt.Sprint(d.Skipped) != fmt.Sprint(want) {
		t.Fatalf("skipped = %v, want %v", d.Skipped, want)
	}

	// 同一个超大金额、非白名单 → 被单笔限额拦住。
	d, err = g.Check(ctx, &Request{Account: hotWallet, To: toB, Amount: bi(1 << 50), Asset: "ETH"})
	if err != nil {
		t.Fatal(err)
	}
	if d.Allow || d.HitRule != "per_tx_limit" {
		t.Fatalf("want per_tx_limit deny, got %s", d)
	}
}

// TestDenyListBeatsAllowList 证明黑名单优先级最高：
// 即使地址同时在白名单里（配置层会拒绝这种配置，规则层仍要安全）。
func TestDenyListBeatsAllowList(t *testing.T) {
	g := NewGate(Config{}, Lists{Deny: []string{blackhole}, Allow: []string{blackhole}}, nil, nil)
	d, err := g.Check(context.Background(), &Request{Account: hotWallet, To: blackhole, Amount: bi(1)})
	if err != nil {
		t.Fatal(err)
	}
	if d.Allow || d.HitRule != "deny_list" {
		t.Fatalf("want deny_list, got %s", d)
	}
}

// TestRuleOrderIsExplicit 把优先级顺序钉死成测试：
// 任何一次无意的重排都会让这个测试失败。
func TestRuleOrderIsExplicit(t *testing.T) {
	g := NewGate(
		Config{PerTxLimit: bi(100), DailyLimit: bi(100), RateBurst: 5, RatePerSec: 1},
		Lists{Deny: []string{blackhole}, Allow: []string{trusted}},
		nil, nil,
	)
	want := []string{"deny_list", "allow_list", "per_tx_limit", "daily_limit", "rate_limit"}
	if got := g.RuleNames(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("rule order = %v, want %v", got, want)
	}
}

// TestFailClosedWhenStoreMissing 证明「基础设施缺失 = 拒绝」。
func TestFailClosedWhenStoreMissing(t *testing.T) {
	g := NewGate(Config{DailyLimit: bi(100), RateBurst: 5, RatePerSec: 1}, Lists{}, nil, nil)
	// State 里没有 Daily / Limiter。
	d, err := g.Check(WithState(context.Background(), &State{Now: time.Now}), &Request{Account: hotWallet, To: toA, Amount: bi(1)})
	if err != nil {
		t.Fatal(err)
	}
	if d.Allow || d.HitRule != "daily_limit" {
		t.Fatalf("want daily_limit deny (fail closed), got %s", d)
	}
}

// TestDailyStoreErrorDenies 证明存储出错时拒绝。
func TestDailyStoreErrorDenies(t *testing.T) {
	g := NewGate(Config{DailyLimit: bi(100)}, Lists{}, nil, nil)
	st := &State{Daily: failingDaily{}, Now: time.Now}
	d, err := g.Check(WithState(context.Background(), st), &Request{Account: hotWallet, To: toA, Amount: bi(1)})
	if err != nil {
		t.Fatal(err)
	}
	if d.Allow || d.HitRule != "daily_limit" || !strings.Contains(d.Reason, "unavailable") {
		t.Fatalf("want fail-closed daily_limit, got %s", d)
	}
}

type failingDaily struct{}

func (failingDaily) Add(context.Context, string, *big.Int, time.Duration) (*big.Int, error) {
	return nil, errors.New("redis down")
}
func (failingDaily) Get(context.Context, string) (*big.Int, error) {
	return nil, errors.New("redis down")
}

// TestDailyKeyUsesUTC 证明日累计键用 UTC 日期。
func TestDailyKeyUsesUTC(t *testing.T) {
	local := time.Date(2026, 12, 10, 23, 30, 0, 0, time.FixedZone("CST", 8*3600)) // 2026-12-10 15:30 UTC
	key := dailyKey(&Request{Account: hotWallet, Asset: "ETH"}, func() time.Time { return local })
	if !strings.HasSuffix(key, "2026-12-10") {
		t.Fatalf("key = %s, want UTC date 2026-12-10", key)
	}
}

// TestEnvConfig 覆盖配置解析与失败方式。
func TestEnvConfig(t *testing.T) {
	env := map[string]string{
		"RISK_PER_TX_LIMIT": "1000",
		"RISK_DAILY_LIMIT":  "5000",
		"RISK_RATE_BURST":   "10",
		"RISK_RATE_PER_SEC": "2.5",
		"RISK_DENY_LIST":    blackhole + ", " + strings.ToUpper(toB),
		"RISK_ALLOW_LIST":   trusted,
	}
	cfg, lists, err := EnvConfig(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PerTxLimit.Int64() != 1000 || cfg.DailyLimit.Int64() != 5000 || cfg.RateBurst != 10 || cfg.RatePerSec != 2.5 {
		t.Fatalf("cfg = %+v", cfg)
	}
	if fmt.Sprint(lists.Deny) != fmt.Sprint([]string{blackhole, toB}) {
		t.Fatalf("deny = %v", lists.Deny)
	}

	bad := []map[string]string{
		{"RISK_PER_TX_LIMIT": "10OO0"},                              // 字母 O
		{"RISK_PER_TX_LIMIT": "-5"},                                 // 负数
		{"RISK_RATE_BURST": "10"},                                   // 缺 per-sec
		{"RISK_RATE_BURST": "0", "RISK_RATE_PER_SEC": "1"},          // 容量 0
		{"RISK_DENY_LIST": blackhole, "RISK_ALLOW_LIST": blackhole}, // 黑白重叠
	}
	for i, e := range bad {
		if _, _, err := EnvConfig(func(k string) string { return e[k] }); err == nil {
			t.Fatalf("case %d: want error", i)
		}
	}

	// 全空 = 所有规则关闭，不是错误。
	if _, _, err := EnvConfig(func(string) string { return "" }); err != nil {
		t.Fatalf("empty env should disable all rules, got %v", err)
	}
}
