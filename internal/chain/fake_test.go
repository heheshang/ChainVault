package chain

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestFake_ScriptedSequence(t *testing.T) {
	f := NewFake(
		[]Step[uint64]{Ok[uint64](1), Fail[uint64](ErrFakeTimeout), Ok[uint64](3)},
		nil,
		nil,
	)

	if h, err := f.Head(context.Background()); err != nil || h != 1 {
		t.Fatalf("call 1 = (%d, %v), want (1, nil)", h, err)
	}
	if _, err := f.Head(context.Background()); !errors.Is(err, ErrFakeTimeout) {
		t.Fatalf("call 2 err = %v, want ErrFakeTimeout", err)
	}
	if h, err := f.Head(context.Background()); err != nil || h != 3 {
		t.Fatalf("call 3 = (%d, %v), want (3, nil)", h, err)
	}
	// 序列耗尽后重复最后一步。
	if h, err := f.Head(context.Background()); err != nil || h != 3 {
		t.Fatalf("call 4 = (%d, %v), want (3, nil) [repeat last]", h, err)
	}
}

func TestFake_InjectedDelay(t *testing.T) {
	f := NewFake(nil, nil, nil)
	f.HeadDelay = 120 * time.Millisecond

	start := time.Now()
	if _, err := f.Head(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 100*time.Millisecond {
		t.Errorf("elapsed = %v, want >= 120ms", elapsed)
	}
}

// 注入延迟必须可被 ctx 打断。
func TestFake_DelayInterruptible(t *testing.T) {
	f := NewFake(nil, nil, nil)
	f.HeadDelay = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := f.Head(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("elapsed = %v, want < 1s", elapsed)
	}
}

func TestFake_SubscribeTransfers(t *testing.T) {
	f := NewFake(nil, nil, nil)
	f.SubscribeEvents = []Transfer{
		{From: "0xa", To: "0xb"},
		{From: "0xb", To: "0xc"},
	}

	ch, err := f.SubscribeTransfers(context.Background(), TransferQuery{FromBlock: 1, ToBlock: 2})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var got []Transfer
	for ev := range ch {
		got = append(got, ev)
	}
	if len(got) != 2 {
		t.Fatalf("received %d events, want 2", len(got))
	}
	if got[0].To != "0xb" || got[1].To != "0xc" {
		t.Errorf("events = %v, want to/from 0xb then 0xc", got)
	}
}

// ctx 取消后订阅 channel 必须关闭，读取循环能退出。
func TestFake_SubscribeCancelClosesChannel(t *testing.T) {
	f := NewFake(nil, nil, nil)
	f.SubscribeEvents = []Transfer{{From: "0xa", To: "0xb"}}

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := f.SubscribeTransfers(ctx, TransferQuery{FromBlock: 1, ToBlock: 2})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	cancel()

	// 无论收到几个事件，channel 最终必须关闭。
	count := 0
	for range ch {
		count++
	}
	if count > 1 {
		t.Errorf("received %d events after cancel, want <= 1", count)
	}
}

func TestFake_SubscribeError(t *testing.T) {
	f := NewFake(nil, nil, nil)
	f.SubscribeErr = ErrFakeUnavailable

	if _, err := f.SubscribeTransfers(context.Background(), TransferQuery{}); !errors.Is(err, ErrFakeUnavailable) {
		t.Fatalf("err = %v, want ErrFakeUnavailable", err)
	}
}

func TestFake_RecordsCalls(t *testing.T) {
	f := NewFake(nil, nil, nil)
	ctx := context.Background()

	if _, err := f.Balance(ctx, "0xabc", 77); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := f.Transfers(ctx, TransferQuery{FromBlock: 1, ToBlock: 9}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if f.BalanceCalls() != 1 {
		t.Errorf("BalanceCalls = %d, want 1", f.BalanceCalls())
	}
	if f.TransfersCalls() != 1 {
		t.Errorf("TransfersCalls = %d, want 1", f.TransfersCalls())
	}
	calls := f.Calls()
	if len(calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(calls))
	}
	if calls[0].Block != 77 || calls[0].Addr != "0xabc" {
		t.Errorf("balance call = %+v, want block 77 addr 0xabc", calls[0])
	}
	if calls[1].Query.FromBlock != 1 || calls[1].Query.ToBlock != 9 {
		t.Errorf("transfers call = %+v, want range [1,9]", calls[1])
	}
}

func TestNormalizeAddress(t *testing.T) {
	tests := []struct {
		in   string
		want Address
	}{
		{"0xAbCdEf", "0xabcdef"},
		{"  0xABC  ", "0xabc"},
		{"abcdef", "0xabcdef"},
		{"", ""},
	}
	for _, tt := range tests {
		if got := NormalizeAddress(tt.in); got != tt.want {
			t.Errorf("NormalizeAddress(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestAddressIsZero(t *testing.T) {
	if !Address("0x0000000000000000000000000000000000000000").IsZero() {
		t.Error("zero address should be zero")
	}
	if Address("0x1").IsZero() {
		t.Error("0x1 should not be zero")
	}
}
