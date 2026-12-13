// 本文件是 walletd 的装配层单元测试：它只验证「适配器」的语义，
// 不重测 wallet / risk 自己的行为（那些在各自包里已有验收测试）。
package main

import (
	"context"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"github.com/kiven/chain/vault/internal/audit"
	"github.com/kiven/chain/vault/internal/risk"
	"github.com/kiven/chain/vault/internal/wallet"
)

// TestDecodeWithdrawRejectsBadInput 覆盖入口校验：畸形输入必须在触链之前被拒。
func TestDecodeWithdrawRejectsBadInput(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"bad json", `{`, "invalid json"},
		{"unknown field", `{"to":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","amount":"1","request_id":"x","nonce":5}`, "invalid json"},
		{"bad address", `{"to":"0x123","amount":"1","request_id":"x"}`, "not a valid address"},
		{"zero amount", `{"to":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","amount":"0","request_id":"x"}`, "positive integer"},
		{"overflow amount", `{"to":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","amount":"340282366920938463463374607431768211456","request_id":"x"}`, "positive integer"},
		{"missing request id", `{"to":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","amount":"1"}`, "request_id is required"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRequest(c.body)
			_, _, err := decodeWithdraw(r)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}

// TestDecodeWithdrawAccepts 验证合法请求被解析成正确的字段。
func TestDecodeWithdrawAccepts(t *testing.T) {
	r := newRequest(`{"to":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","amount":"42","request_id":"wd-1","gas_limit":21000}`)
	body, req, err := decodeWithdraw(r)
	if err != nil {
		t.Fatal(err)
	}
	if body.GasLimit != 21000 {
		t.Fatalf("gas_limit = %d", body.GasLimit)
	}
	if req.Amount != 42 || req.RequestID != "wd-1" {
		t.Fatalf("req = %+v", req)
	}
	if req.To != common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa") {
		t.Fatalf("to = %s", req.To)
	}
}

// TestRiskCheckerUsesRealGate 验证适配器把 wallet 的请求正确转成 risk 的请求，
// 并且命中的规则名原样返回（不是被适配器抹平）。
func TestRiskCheckerUsesRealGate(t *testing.T) {
	rec := &risk.MemoryRecorder{}
	gate := risk.NewGate(risk.Config{PerTxLimit: big.NewInt(100)}, risk.Lists{}, rec, nil)
	checker := riskChecker{gate: gate, state: &risk.State{
		Daily: risk.NewMemoryDailyStore(), Now: time.Now,
	}}

	over, err := checker.Check(context.Background(), &wallet.RiskRequest{
		Account: "0xaaa", To: "0xbbb", Amount: "101", Asset: "ETH", RequestID: "r1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if over.Allow || over.HitRule != "per_tx_limit" {
		t.Fatalf("over = %+v, want denied by per_tx_limit", over)
	}

	ok, err := checker.Check(context.Background(), &wallet.RiskRequest{
		Account: "0xaaa", To: "0xbbb", Amount: "100", Asset: "ETH", RequestID: "r2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok.Allow {
		t.Fatalf("ok = %+v, want allowed", ok)
	}
	// 两次判定都留了痕。
	if n := len(rec.Events()); n != 2 {
		t.Fatalf("risk events = %d, want 2", n)
	}
}

// TestOutcomeOf 锁定指标的有限标签集（基数受控）。
func TestOutcomeOf(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{wallet.ErrRiskRejected, "risk_rejected"},
		{wallet.ErrAddressMismatch, "address_mismatch"},
		{context.DeadlineExceeded, "failed"},
	}
	for _, c := range cases {
		if got := outcomeOf(c.err); got != c.want {
			t.Fatalf("outcomeOf(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

// TestReviewRiskEvent 验证复核接口：非法状态被拒、终态回写冲突。
func TestReviewRiskEvent(t *testing.T) {
	rec := &fakeReviewer{pending: []risk.Event{{RequestID: "r1"}}}
	h := &handler{reviewer: rec, audit: mustAudit(t), logger: slog.New(slog.DiscardHandler)}

	// 列表。
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/risk/pending?limit=5", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"count":1`) {
		t.Fatalf("list: code=%d body=%s", w.Code, w.Body.String())
	}

	// 非法状态。
	w = httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/risk/review",
		strings.NewReader(`{"request_id":"r1","state":"pending"}`)))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("bad state: code=%d", w.Code)
	}

	// 正常回写。
	w = httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/risk/review",
		strings.NewReader(`{"request_id":"r1","state":"approved","note":"ok"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("review: code=%d body=%s", w.Code, w.Body.String())
	}

	// 终态再改 → 409。
	rec.err = context.Canceled
	w = httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/risk/review",
		strings.NewReader(`{"request_id":"r1","state":"rejected"}`)))
	if w.Code != http.StatusConflict {
		t.Fatalf("second review: code=%d", w.Code)
	}
}

// TestRoutesWithoutReviewer 验证没有持久化留痕时不暴露复核面。
func TestRoutesWithoutReviewer(t *testing.T) {
	h := &handler{audit: mustAudit(t), logger: slog.New(slog.DiscardHandler)}
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/risk/pending", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("code = %d, want 404", w.Code)
	}
}

type fakeReviewer struct {
	pending []risk.Event
	err     error
}

func (f *fakeReviewer) ListPending(_ context.Context, _ int) ([]risk.Event, error) {
	return f.pending, nil
}

func (f *fakeReviewer) ReviewEvent(_ context.Context, _ string, _ risk.ReviewState, _ string) error {
	return f.err
}

func mustAudit(t *testing.T) *audit.Log {
	t.Helper()
	l, err := audit.Open(filepath.Join(t.TempDir(), "audit.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// newRequest 构造带 JSON body 的 POST 请求。
func newRequest(body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/withdraw", strings.NewReader(body))
}
