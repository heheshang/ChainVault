package wallet

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/kiven/chain/vault/internal/risk"
)

// 本文件是 P7 通关标准的端到端验收：
//
//	派生地址 → 加密存私钥 → 风控判定 → 签名 → 广播
//
// 每一步都断言，不是只跑通：
//   - 派生地址与 cast 对照表一致；
//   - 信封里的 keyID 是当前主密钥版本，解出的私钥能派回同一地址；
//   - 风控用的是真正的 internal/risk.Gate（不是桩），拦下的请求不签名、不广播；
//   - 签名后的交易能被 types.Sender 反解出正确的发送方；
//   - 广播只发生一次、且是签名后的那笔。

// fakeBroadcaster 记录广播过的交易。
type fakeBroadcaster struct {
	sent []*types.Transaction
	err  error
}

func (b *fakeBroadcaster) SendTransaction(_ context.Context, tx *types.Transaction) error {
	if b.err != nil {
		return b.err
	}
	b.sent = append(b.sent, tx)
	return nil
}

// keyedSigner 是持有私钥的测试签名器。
type keyedSigner struct{ key []byte }

func (s keyedSigner) Address(context.Context) (common.Address, error) {
	k, err := privateKeyFromBytes(s.key)
	if err != nil {
		return common.Address{}, err
	}
	defer zeroECDSAKey(k)
	return AddressFromPrivateKey(k), nil
}

func (s keyedSigner) SignTx(_ context.Context, tx *types.Transaction, chainID int64) (*types.Transaction, error) {
	k, err := privateKeyFromBytes(s.key)
	if err != nil {
		return nil, err
	}
	defer zeroECDSAKey(k)
	return types.SignTx(tx, types.LatestSignerForChainID(big.NewInt(chainID)), k)
}

// riskAdapter 把 risk.Gate 适配成 wallet.RiskChecker。
//
// 风控的状态（日累计 / 频控存储、时钟）通过 context 注入：
// wallet 不认识 risk.State，适配器是唯一知道两边的人。
type riskAdapter struct {
	gate  *risk.Gate
	state *risk.State
}

func (a riskAdapter) Check(ctx context.Context, req *RiskRequest) (RiskDecision, error) {
	ctx = risk.WithState(ctx, a.state)
	amount, ok := new(big.Int).SetString(req.Amount, 10)
	if !ok {
		return RiskDecision{}, fmt.Errorf("bad amount %q", req.Amount)
	}
	d, err := a.gate.Check(ctx, &risk.Request{
		Account:   req.Account,
		To:        req.To,
		Amount:    amount,
		Asset:     req.Asset,
		RequestID: req.RequestID,
	})
	if err != nil {
		return RiskDecision{}, err
	}
	return RiskDecision{Allow: d.Allow, HitRule: d.HitRule, Reason: d.Reason}, nil
}

const testChainID = 1337

// hardhat0Key 是 hardhat#0 的私钥（cast 生成，与 hd_test.go 的向量同源）。
var hardhat0Key = mustDecodeHex("ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80")

// newWithdrawer 装配一条完整链路。
func newWithdrawer(t *testing.T, rec *risk.MemoryRecorder, cfg risk.Config, lists risk.Lists) (*Withdrawer, *fakeBroadcaster) {
	t.Helper()
	provider := testProvider(t, "v1", "v1")
	sealer, err := NewSealer(provider)
	if err != nil {
		t.Fatal(err)
	}
	gate := risk.NewGate(cfg, lists, rec, nil)
	st := &risk.State{
		Daily:   risk.NewMemoryDailyStore(),
		Limiter: risk.NewMemoryRateLimiter(1000, 1000),
		Now:     time.Now,
	}
	bc := &fakeBroadcaster{}
	w := &Withdrawer{
		Mastern:     hardhatMnemonic,
		Sealer:      sealer,
		Signer:      keyedSigner{key: hardhat0Key},
		Broadcaster: bc,
		Risk:        riskAdapter{gate: gate, state: st},
		ChainID:     testChainID,
	}
	return w, bc
}

// TestWithdrawEndToEnd 走通整条链路并逐���断言。
func TestWithdrawEndToEnd(t *testing.T) {
	rec := &risk.MemoryRecorder{}
	w, bc := newWithdrawer(t, rec, risk.Config{
		PerTxLimit: big.NewInt(1_000_000),
		DailyLimit: big.NewInt(5_000_000),
		RateBurst:  10,
		RatePerSec: 1,
	}, risk.Lists{Allow: []string{"0x7777777777777777777777777777777777777777"}})

	req := WithdrawRequest{
		Index:     0,
		To:        common.HexToAddress("0x7777777777777777777777777777777777777777"),
		Amount:    500,
		Nonce:     7,
		GasLimit:  21000,
		GasFeeCap: 30,
		GasTipCap: 1,
		RequestID: "wd-1",
	}
	res, err := w.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}

	// 1. 派生地址 = cast 对照表里 hardhat#0。
	if want := common.HexToAddress("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"); res.From != want {
		t.Fatalf("derived %s, want %s", res.From, want)
	}
	// 2. 信封版本。
	if res.KeyID != "v1" {
		t.Fatalf("keyID = %q", res.KeyID)
	}
	// 3. 风控：白名单放行。
	if res.RiskHit != "allow_list" {
		t.Fatalf("risk hit = %q, want allow_list", res.RiskHit)
	}
	// 4. 签名正确：反解发送方 == 派生地址。
	sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(testChainID)), res.Tx)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	if sender != res.From {
		t.Fatalf("tx sender %s != derived %s", sender, res.From)
	}
	// 5. 广播恰好一次，且是同一笔。
	if len(bc.sent) != 1 || bc.sent[0].Hash() != res.TxHash {
		t.Fatalf("broadcast = %d txs, want exactly the signed one", len(bc.sent))
	}
	// 6. 留痕：风控事件已写入。
	evs := rec.Events()
	if len(evs) != 1 || !evs[0].Allow || evs[0].RequestID != "wd-1" {
		t.Fatalf("risk events = %+v", evs)
	}
}

// TestWithdrawBlockedByRisk 证明被风控拦下的请求既不签名也不广播。
func TestWithdrawBlockedByRisk(t *testing.T) {
	rec := &risk.MemoryRecorder{}
	w, bc := newWithdrawer(t, rec, risk.Config{PerTxLimit: big.NewInt(100)}, risk.Lists{})

	_, err := w.Execute(context.Background(), WithdrawRequest{
		Index: 0, To: common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		Amount: 101, GasLimit: 21000, RequestID: "wd-blocked",
	})
	if !errors.Is(err, ErrRiskRejected) {
		t.Fatalf("err = %v, want ErrRiskRejected", err)
	}
	if len(bc.sent) != 0 {
		t.Fatalf("broadcast happened despite risk rejection: %d", len(bc.sent))
	}
	evs := rec.Events()
	if len(evs) != 1 || evs[0].Allow || evs[0].HitRule != "per_tx_limit" {
		t.Fatalf("risk events = %+v", evs)
	}
	if evs[0].Amount != "101" {
		t.Fatalf("event amount = %q, want the original request amount", evs[0].Amount)
	}
}

// TestWithdrawBroadcastFailure 证明广播失败会向上返回错误。
func TestWithdrawBroadcastFailure(t *testing.T) {
	w, bc := newWithdrawer(t, &risk.MemoryRecorder{}, risk.Config{}, risk.Lists{})
	bc.err = errors.New("node down")
	_, err := w.Execute(context.Background(), WithdrawRequest{
		Index: 0, To: common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		Amount: 1, GasLimit: 21000,
	})
	if err == nil || errors.Is(err, ErrRiskRejected) {
		t.Fatalf("err = %v, want broadcast error", err)
	}
}

// TestWithdrawAddressMismatch 证明「信封里的私钥与派生地址不符」时拒绝签名。
func TestWithdrawAddressMismatch(t *testing.T) {
	provider := testProvider(t, "v1", "v1")
	sealer, _ := NewSealer(provider)
	// 签名器持有的私钥是另一个（testPrivateKey 对应 hardhat#0，但这里索引 1）。
	bc := &fakeBroadcaster{}
	w := &Withdrawer{
		Mastern:     hardhatMnemonic,
		Sealer:      sealer,
		Signer:      keyedSigner{key: hardhat0Key},
		Broadcaster: bc,
		ChainID:     testChainID,
	}
	_, err := w.Execute(context.Background(), WithdrawRequest{
		Index: 1, To: common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		Amount: 1, GasLimit: 21000,
	})
	if !errors.Is(err, ErrAddressMismatch) {
		t.Fatalf("err = %v, want ErrAddressMismatch", err)
	}
	if len(bc.sent) != 0 {
		t.Fatal("broadcast happened despite address mismatch")
	}
}
