package monitor

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// SourceFunc 把函数适配成 Source。
type SourceFunc func(context.Context, chain.TransferQuery) (<-chan chain.Transfer, error)

func (f SourceFunc) SubscribeTransfers(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
	return f(ctx, q)
}

func addr(s string) chain.Address { return chain.NormalizeAddress(s) }

func transfer(from, to string, amount int64, block uint64, logIndex uint32) chain.Transfer {
	return chain.Transfer{
		Token:    addr("0xdac17f958d2ee523a2206206994597c13d831ec7"),
		From:     addr(from),
		To:       addr(to),
		Amount:   big.NewInt(amount),
		TxHash:   chain.Hash(fmt.Sprintf("0x%04x%04x", block, logIndex)),
		Block:    block,
		LogIndex: logIndex,
	}
}

// stream 返回一个「先推完 events 再挂住」的 channel。
//
// 挂住而不是关闭：关闭会触发 worker 的重订阅路径，测试里会看到重复事件。
// 生产实现（eth.Subscriber）同样只在断线时关闭。
func stream(ctx context.Context, events []chain.Transfer) <-chan chain.Transfer {
	ch := make(chan chain.Transfer, len(events))
	for _, ev := range events {
		ch <- ev
	}
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}

// collect 从 ch 里收 n 条事件（或超时）。
func collect(t *testing.T, ch <-chan Event, n int) []Event {
	t.Helper()
	var out []Event
	timeout := time.After(2 * time.Second)
	for len(out) < n {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %d events, want %d", len(out), n)
			}
			out = append(out, ev)
		case <-timeout:
			t.Fatalf("timed out after %d events, want %d", len(out), n)
		}
	}
	return out
}

// TestWatcherFansInAllTargets 验证多目标事件汇入同一个 channel，且带上目标名。
func TestWatcherFansInAllTargets(t *testing.T) {
	a := addr("0x1111111111111111111111111111111111111111")
	b := addr("0x2222222222222222222222222222222222222222")
	src := SourceFunc(func(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
		if len(q.Recipients) == 1 && q.Recipients[0] == a {
			return stream(ctx, []chain.Transfer{transfer("0x9", string(a), 100, 1, 0)}), nil
		}
		return stream(ctx, []chain.Transfer{transfer("0x9", string(b), 200, 2, 1)}), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewWatcher(WatcherConfig{Targets: []Target{
		{Name: "to-a", Recipients: []chain.Address{a}},
		{Name: "to-b", Recipients: []chain.Address{b}},
	}}, src)

	ch, err := w.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := collect(t, ch, 2)

	names := map[string]bool{}
	for _, ev := range got {
		names[ev.Target] = true
	}
	if !names["to-a"] || !names["to-b"] {
		t.Fatalf("targets = %v, want both to-a and to-b", names)
	}
	if n := w.ActiveTargets(); n != 2 {
		t.Fatalf("active targets = %d, want 2", n)
	}
}

// TestWatcherRejectsEmptyTargets 验证空配置直接报错，而不是静默空转。
func TestWatcherRejectsEmptyTargets(t *testing.T) {
	_, err := NewWatcher(WatcherConfig{}, SourceFunc(nil)).Run(context.Background())
	if !errors.Is(err, ErrNoTargets) {
		t.Fatalf("err = %v, want ErrNoTargets", err)
	}
}

// TestWatcherValidatesTarget 验证非法目标在启动时被拒。
func TestWatcherValidatesTarget(t *testing.T) {
	w := NewWatcher(WatcherConfig{Targets: []Target{
		{Name: "", MinAmount: nil},
	}}, SourceFunc(nil))
	if err := w.Validate(); err == nil {
		t.Fatal("expected error for empty target name")
	}

	w = NewWatcher(WatcherConfig{Targets: []Target{
		{Name: "neg", MinAmount: big.NewInt(-1)},
	}}, SourceFunc(nil))
	if err := w.Validate(); !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("err = %v, want ErrInvalidThreshold", err)
	}
}

// TestWatcherPassesFiltersToSource 验证目标配置被完整翻译成查询条件。
func TestWatcherPassesFiltersToSource(t *testing.T) {
	var (
		mu      sync.Mutex
		queries []chain.TransferQuery
	)
	src := SourceFunc(func(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
		mu.Lock()
		queries = append(queries, q)
		mu.Unlock()
		return stream(ctx, nil), nil
	})

	token := addr("0xdac17f958d2ee523a2206206994597c13d831ec7")
	who := addr("0x1111111111111111111111111111111111111111")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := NewWatcher(WatcherConfig{Targets: []Target{{
		Name:       "t",
		Token:      token,
		Recipients: []chain.Address{who},
		MinAmount:  big.NewInt(500),
	}}}, src).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// 触发一次读取，确保 worker 已经启动并订阅。
	go func() {
		for range ch {
		}
	}()
	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		n := len(queries)
		mu.Unlock()
		if n > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("source never subscribed")
		case <-time.After(5 * time.Millisecond):
		}
	}

	mu.Lock()
	q := queries[0]
	mu.Unlock()
	if len(q.Tokens) != 1 || q.Tokens[0] != token {
		t.Fatalf("tokens = %v, want [%s]", q.Tokens, token)
	}
	if len(q.Recipients) != 1 || q.Recipients[0] != who {
		t.Fatalf("recipients = %v, want [%s]", q.Recipients, who)
	}
	if q.MinAmount == nil || q.MinAmount.Int64() != 500 {
		t.Fatalf("min amount = %v, want 500", q.MinAmount)
	}
}

// TestWatcherIsolatesFailingTarget 验证一个目标订阅失败不影响其他目标。
func TestWatcherIsolatesFailingTarget(t *testing.T) {
	good := addr("0x1111111111111111111111111111111111111111")
	src := SourceFunc(func(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
		if len(q.Recipients) == 1 && q.Recipients[0] == addr("0x2222222222222222222222222222222222222222") {
			return nil, errors.New("boom")
		}
		return stream(ctx, []chain.Transfer{transfer("0x9", string(good), 1, 1, 0)}), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := NewWatcher(WatcherConfig{
		BaseBackoff: 5 * time.Millisecond,
		Targets: []Target{
			{Name: "broken", Recipients: []chain.Address{addr("0x2222222222222222222222222222222222222222")}},
			{Name: "good", Recipients: []chain.Address{good}},
		},
	}, src).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}

	got := collect(t, ch, 1)
	if got[0].Target != "good" {
		t.Fatalf("target = %s, want good", got[0].Target)
	}
}

// TestWatcherGivesUpAfterMaxRetries 验证重试耗尽后目标停止，而不是无限重试。
//
// 事件流本身不关闭：其余目标还在工作，进程也不该因此退出。
// 判据是 ActiveTargets 归零（指标据此告警）。
func TestWatcherGivesUpAfterMaxRetries(t *testing.T) {
	src := SourceFunc(func(context.Context, chain.TransferQuery) (<-chan chain.Transfer, error) {
		return nil, errors.New("node down")
	})
	w := NewWatcher(WatcherConfig{
		BaseBackoff: time.Millisecond,
		MaxBackoff:  time.Millisecond,
		MaxRetries:  3,
		Targets:     []Target{{Name: "t"}},
	}, src)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(3 * time.Second)
	for w.ActiveTargets() != 0 {
		select {
		case <-deadline:
			t.Fatal("watcher did not give up after exhausting retries")
		case <-time.After(time.Millisecond):
		}
	}
}

// TestWatcherRespectsContextCancel 验证 ctx 取消后 channel 关闭、无 goroutine 泄漏。
func TestWatcherRespectsContextCancel(t *testing.T) {
	block := make(chan chain.Transfer) // 永不关闭、永不发送
	w := NewWatcher(WatcherConfig{Targets: []Target{{Name: "blocked"}}},
		SourceFunc(func(context.Context, chain.TransferQuery) (<-chan chain.Transfer, error) {
			return block, nil
		}))

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := w.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected channel to be closed after cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("channel not closed after cancel (goroutine leak)")
	}
}

// TestWatcherResubscribesAfterStreamEnds 验证订阅流结束后自动重订阅（不丢线）。
func TestWatcherResubscribesAfterStreamEnds(t *testing.T) {
	var (
		mu    sync.Mutex
		calls int
	)
	src := SourceFunc(func(_ context.Context, _ chain.TransferQuery) (<-chan chain.Transfer, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		ch := make(chan chain.Transfer, 1)
		ch <- transfer("0x9", "0x1", int64(n), uint64(n), 0)
		close(ch) // 模拟断流
		return ch, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := NewWatcher(WatcherConfig{
		BaseBackoff: time.Millisecond,
		Targets:     []Target{{Name: "t"}},
	}, src).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}

	got := collect(t, ch, 3)
	for i, ev := range got {
		if ev.Transfer.Block != uint64(i+1) {
			t.Fatalf("event %d block = %d, want %d", i, ev.Transfer.Block, i+1)
		}
	}
}

// TestWatcherCatchesUpAfterDisconnect 验证断线重订阅前会补扫断线区间。
func TestWatcherCatchesUpAfterDisconnect(t *testing.T) {
	var (
		mu      sync.Mutex
		calls   int
		catchUp []uint64 // 每次 CatchUp 的 from
	)
	src := SourceFunc(func(_ context.Context, _ chain.TransferQuery) (<-chan chain.Transfer, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		ch := make(chan chain.Transfer, 1)
		ch <- transfer("0x9", "0x1", 1, uint64(n), 0)
		close(ch) // 立即断流，触发 CatchUp
		return ch, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := NewWatcher(WatcherConfig{
		BaseBackoff: time.Millisecond,
		Targets:     []Target{{Name: "t"}},
		CatchUp: func(_ context.Context, _ Target, from uint64) ([]chain.Transfer, error) {
			mu.Lock()
			catchUp = append(catchUp, from)
			mu.Unlock()
			return []chain.Transfer{transfer("0x9", "0x1", 1, 100, 0)}, nil
		},
	}, src).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// 第一条实时事件 + 1 条补扫事件。
	got := collect(t, ch, 2)

	mu.Lock()
	defer mu.Unlock()
	if len(catchUp) == 0 {
		t.Fatal("CatchUp was never called after disconnect")
	}
	// 第一条实时事件在块 1，补扫应从 2 开始。
	if catchUp[0] != 2 {
		t.Fatalf("catch-up from = %d, want 2 (last forwarded block + 1)", catchUp[0])
	}
	if got[1].Transfer.Block != 100 {
		t.Fatalf("catch-up event block = %d, want 100", got[1].Transfer.Block)
	}
}

// TestWatcherReloadAddsAndRemovesTargets 验证热更新按 Name 增量生效。
func TestWatcherReloadAddsAndRemovesTargets(t *testing.T) {
	src := SourceFunc(func(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
		return stream(ctx, nil), nil
	})
	w := NewWatcher(WatcherConfig{
		BaseBackoff: time.Millisecond,
		Targets:     []Target{{Name: "a", Recipients: []chain.Address{addr("0x1")}}},
	}, src)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}

	added, removed, kept, err := w.Reload([]Target{
		{Name: "a", Recipients: []chain.Address{addr("0x1")}},
		{Name: "b", Recipients: []chain.Address{addr("0x2")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if added != 1 || removed != 0 || kept != 1 {
		t.Fatalf("reload = (%d,%d,%d), want (1,0,1)", added, removed, kept)
	}

	added, removed, kept, err = w.Reload([]Target{{Name: "b", Recipients: []chain.Address{addr("0x2")}}})
	if err != nil {
		t.Fatal(err)
	}
	if added != 0 || removed != 1 || kept != 1 {
		t.Fatalf("reload = (%d,%d,%d), want (0,1,1)", added, removed, kept)
	}

	// 目标 b 仍在工作，a 已退出。
	deadline := time.After(2 * time.Second)
	for w.ActiveTargets() != 1 {
		select {
		case <-deadline:
			t.Fatalf("active targets = %d, want 1", w.ActiveTargets())
		case <-time.After(time.Millisecond):
		}
	}
}

// TestWatcherReloadRestartsChangedTarget 验证同名但参数变化的目标会被重启。
func TestWatcherReloadRestartsChangedTarget(t *testing.T) {
	var (
		mu      sync.Mutex
		queried []chain.Address
	)
	src := SourceFunc(func(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
		mu.Lock()
		if len(q.Recipients) == 1 {
			queried = append(queried, q.Recipients[0])
		}
		mu.Unlock()
		return stream(ctx, nil), nil
	})
	w := NewWatcher(WatcherConfig{
		BaseBackoff: time.Millisecond,
		Targets:     []Target{{Name: "t", Recipients: []chain.Address{addr("0x1")}}},
	}, src)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}

	added, removed, kept, err := w.Reload([]Target{{Name: "t", Recipients: []chain.Address{addr("0x2")}}})
	if err != nil {
		t.Fatal(err)
	}
	if added != 1 || removed != 1 || kept != 0 {
		t.Fatalf("reload = (%d,%d,%d), want (1,1,0)", added, removed, kept)
	}

	// 新订阅应该以新地址发起。
	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		found := false
		for _, a := range queried {
			if a == addr("0x2") {
				found = true
			}
		}
		mu.Unlock()
		if found {
			return
		}
		select {
		case <-deadline:
			t.Fatal("changed target was not resubscribed with new parameters")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// TestWatcherReloadRejectsInvalidTarget 验证非法目标不会部分生效。
func TestWatcherReloadRejectsInvalidTarget(t *testing.T) {
	w := NewWatcher(WatcherConfig{Targets: []Target{{Name: "a"}}}, SourceFunc(nil))
	if _, _, _, err := w.Reload([]Target{{Name: ""}}); err == nil {
		t.Fatal("expected error for empty target name")
	}
	if err := w.Validate(); err != nil {
		t.Fatalf("rejected reload must not change the target set: %v", err)
	}
}
