package audit

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// addr1 / addr2 是测试用地址。
const (
	addr1 = "0x1111111111111111111111111111111111111111"
	addr2 = "0x2222222222222222222222222222222222222222"
)

// mustBig 把十进制字符串转成 big.Int，测试里写死期望值更直观。
func mustBig(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic("invalid big int: " + s)
	}
	return v
}

// transfer 构造一条转账。
func transfer(from, to string, amount string, block uint64) chain.Transfer {
	return chain.Transfer{
		From:   chain.NormalizeAddress(from),
		To:     chain.NormalizeAddress(to),
		Amount: mustBig(amount),
		Block:  block,
		TxHash: chain.Hash("0xabc"),
	}
}

func TestReceivedInRange_NoTransfer(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer]([]chain.Transfer{}),
	})
	c := NewChecker(fake)

	got, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Received {
		t.Errorf("Received = true, want false (no transfers)")
	}
	if got.Count != 0 {
		t.Errorf("Count = %d, want 0", got.Count)
	}
	if got.Total.Sign() != 0 {
		t.Errorf("Total = %s, want 0", got.Total.String())
	}
}

func TestReceivedInRange_HasTransfer(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer]([]chain.Transfer{
			transfer(addr2, addr1, "1000", 150),
		}),
	})
	c := NewChecker(fake)

	got, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !got.Received {
		t.Errorf("Received = false, want true")
	}
	if got.Count != 1 {
		t.Errorf("Count = %d, want 1", got.Count)
	}
	if got.Total.Cmp(mustBig("1000")) != 0 {
		t.Errorf("Total = %s, want 1000", got.Total.String())
	}
}

// 大额转账：USDT 的 6 位精度，305311000 最小单位 = 305.311000。
// 这里断言的是最小单位整数（接口层不做 decimals 换算）。
func TestReceivedInRange_SumsAmounts(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer]([]chain.Transfer{
			transfer(addr2, addr1, "305311000", 150),
			transfer(addr2, addr1, "694689000", 160),
		}),
	})
	c := NewChecker(fake)

	got, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Count != 2 {
		t.Errorf("Count = %d, want 2", got.Count)
	}
	want := mustBig("1000000000") // 305311000 + 694689000
	if got.Total.Cmp(want) != 0 {
		t.Errorf("Total = %s, want %s", got.Total.String(), want.String())
	}
}

// 实现层若不严格过滤 Recipients，用例层仍只统计转入该地址的转账。
func TestReceivedInRange_IgnoresOtherRecipients(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer]([]chain.Transfer{
			transfer(addr1, addr2, "500", 150),
			transfer(addr2, addr1, "700", 160),
		}),
	})
	c := NewChecker(fake)

	got, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Count != 1 {
		t.Errorf("Count = %d, want 1", got.Count)
	}
	if got.Total.Cmp(mustBig("700")) != 0 {
		t.Errorf("Total = %s, want 700", got.Total.String())
	}
}

// 查询条件必须带正确的地址与显式区块区间。
func TestReceivedInRange_PassesExplicitRange(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer](nil),
	})
	c := NewChecker(fake)

	if _, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	calls := fake.Calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	q := calls[0].Query
	if q.FromBlock != 100 || q.ToBlock != 200 {
		t.Errorf("range = [%d, %d], want [100, 200]", q.FromBlock, q.ToBlock)
	}
	if len(q.Recipients) != 1 || q.Recipients[0] != chain.NormalizeAddress(addr1) {
		t.Errorf("Recipients = %v, want [%s]", q.Recipients, chain.NormalizeAddress(addr1))
	}
}

// 地址大小写混写必须归一化到同一个账户。
func TestReceivedInRange_NormalizesAddress(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Ok[[]chain.Transfer]([]chain.Transfer{
			transfer(addr2, "0x1111111111111111111111111111111111111111", "42", 150),
		}),
	})
	c := NewChecker(fake)

	got, err := c.ReceivedInRange(context.Background(), chain.Address("0x1111111111111111111111111111111111111111"), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !got.Received || got.Count != 1 {
		t.Errorf("Received = %v, Count = %d, want true/1", got.Received, got.Count)
	}
}

func TestReceivedInRange_InvalidRange(t *testing.T) {
	fake := chain.NewFake(nil, nil, nil)
	c := NewChecker(fake)

	tests := []struct {
		name     string
		from, to uint64
	}{
		{"toBlock 为 0", 100, 0},
		{"from 大于 to", 200, 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), tt.from, tt.to); err == nil {
				t.Fatalf("expected error for range [%d, %d]", tt.from, tt.to)
			}
		})
	}
	// 非法区间不应该打到链上。
	if n := fake.TransfersCalls(); n != 0 {
		t.Errorf("Transfers calls = %d, want 0", n)
	}
}

// 节点错误必须原样传播（包装后仍可 errors.Is 命中）。
func TestReceivedInRange_PropagatesError(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Fail[[]chain.Transfer](chain.ErrFakeTimeout),
	})
	c := NewChecker(fake)

	_, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, chain.ErrFakeTimeout) {
		t.Errorf("error = %v, want it to wrap %v", err, chain.ErrFakeTimeout)
	}
}

// 注入延迟 + ctx 超时：ctx 取消必须立刻返回，而不是睡满延迟。
func TestReceivedInRange_RespectsContextCancel(t *testing.T) {
	fake := chain.NewFake(nil, nil, nil)
	fake.TransfersDelay = 5 * time.Second
	c := NewChecker(fake)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := c.ReceivedInRange(ctx, chain.Address(addr1), 100, 200)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Errorf("elapsed = %v, want < 1s (delay must be interruptible)", elapsed)
	}
}

// 脚本化序列：先失败后成功 —— 重试逻辑的原材料。
func TestReceivedInRange_ScriptedSequence(t *testing.T) {
	fake := chain.NewFake(nil, nil, []chain.Step[[]chain.Transfer]{
		chain.Fail[[]chain.Transfer](chain.ErrFakeUnavailable),
		chain.Ok[[]chain.Transfer]([]chain.Transfer{
			transfer(addr2, addr1, "10", 150),
		}),
	})
	c := NewChecker(fake)

	if _, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200); err == nil {
		t.Fatal("expected first call to fail")
	}
	got, err := c.ReceivedInRange(context.Background(), chain.Address(addr1), 100, 200)
	if err != nil {
		t.Fatalf("unexpected error on second call: %v", err)
	}
	if !got.Received {
		t.Error("Received = false, want true")
	}
}

// ReceivedSinceHead：先用 Head 固定块高，再查询。
func TestReceivedSinceHead_UsesHead(t *testing.T) {
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Ok[uint64](555)},
		nil,
		[]chain.Step[[]chain.Transfer]{
			chain.Ok[[]chain.Transfer]([]chain.Transfer{
				transfer(addr2, addr1, "77", 500),
			}),
		},
	)
	c := NewChecker(fake)

	got, err := c.ReceivedSinceHead(context.Background(), chain.Address(addr1), 400)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !got.Received {
		t.Error("Received = false, want true")
	}
	if got.ToBlock != 555 {
		t.Errorf("ToBlock = %d, want 555 (the head we snapshotted)", got.ToBlock)
	}
	if got.FromBlock != 400 {
		t.Errorf("FromBlock = %d, want 400", got.FromBlock)
	}
}

// Head 失败时不查询区间。
func TestReceivedSinceHead_HeadError(t *testing.T) {
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Fail[uint64](chain.ErrFakeUnavailable)},
		nil,
		nil,
	)
	c := NewChecker(fake)

	_, err := c.ReceivedSinceHead(context.Background(), chain.Address(addr1), 400)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, chain.ErrFakeUnavailable) {
		t.Errorf("error = %v, want it to wrap %v", err, chain.ErrFakeUnavailable)
	}
	if n := fake.TransfersCalls(); n != 0 {
		t.Errorf("Transfers calls = %d, want 0", n)
	}
}

// 全新私链（head == 0）不是错误，只是区间为空。
func TestReceivedSinceHead_EmptyChain(t *testing.T) {
	fake := chain.NewFake([]chain.Step[uint64]{chain.Ok[uint64](0)}, nil, nil)
	c := NewChecker(fake)

	got, err := c.ReceivedSinceHead(context.Background(), chain.Address(addr1), 400)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Received {
		t.Error("Received = true, want false on an empty chain")
	}
	if n := fake.TransfersCalls(); n != 0 {
		t.Errorf("Transfers calls = %d, want 0", n)
	}
}
