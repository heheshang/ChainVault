// 本文件是 walletd 的装配层单元测试：它只验证「适配器」的语义，
// 不重测 wallet / risk 自己的行为（那些在各自包里已有验收测试）。
package main

import (
	"context"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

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

// newRequest 构造带 JSON body 的 POST 请求。
func newRequest(body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/withdraw", strings.NewReader(body))
}
