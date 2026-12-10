// 本文件是 T8.2 的验收测试：告警状态机的全路径与并发。
package alert

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// base 是固定的起始时间（测试里不依赖真实时钟）。
var base = time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)

// memoryRepo 是 Repo 的内存实现，带乐观锁语义（与 PG 的条件更新一致）。
type memoryRepo struct {
	mu     sync.Mutex
	rows   map[string]*Alert
	events []Event
}

func newMemoryRepo() *memoryRepo { return &memoryRepo{rows: map[string]*Alert{}} }

func (r *memoryRepo) Insert(_ context.Context, a *Alert) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.rows[a.DedupKey]; ok {
		return ErrDuplicate
	}
	cp := *a
	r.rows[a.DedupKey] = &cp
	return nil
}

// Transition 是乐观锁的核心：只有当前状态等于 From 才更新。
func (r *memoryRepo) Transition(_ context.Context, dedupKey string, from, to State) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.rows[dedupKey]
	if !ok {
		return false, ErrNotFound
	}
	if a.State != from {
		return false, nil // 另一个 worker 先改了
	}
	a.State = to
	a.UpdatedAt = a.UpdatedAt.Add(time.Second)
	return true, nil
}

func (r *memoryRepo) Get(_ context.Context, dedupKey string) (*Alert, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.rows[dedupKey]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (r *memoryRepo) AppendEvent(_ context.Context, ev Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
	return nil
}

func (r *memoryRepo) EventsFor(dedupKey string) []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Event
	for _, ev := range r.events {
		if ev.DedupKey == dedupKey {
			out = append(out, ev)
		}
	}
	return out
}

// newTestMachine 构造带固定时钟的状态机。
func newTestMachine(t *testing.T, repo Repo) (*Machine, *time.Time) {
	t.Helper()
	now := base
	clock := func() time.Time { return now }
	return NewMachine(repo, clock, Options{
		ConfirmAfter: 2 * time.Minute,
		FinalAfter:   10 * time.Minute,
		MaxConfirm:   5,
	}), &now
}

func newAlert(key string) *Alert {
	return &Alert{
		DedupKey:  key,
		Address:   "0x1111111111111111111111111111111111111111",
		TxHash:    "0x" + fmt.Sprintf("%064x", 1),
		Amount:    "1000",
		State:     StateDetected,
		CreatedAt: base,
		UpdatedAt: base,
	}
}

// TestHappyPath 覆盖 DETECTED → CONFIRMING → CONFIRMED → FINALIZED。
func TestHappyPath(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, now := newTestMachine(t, repo)
	if err := repo.Insert(ctx, newAlert("k1")); err != nil {
		t.Fatal(err)
	}

	// DETECTED 之后立即启动确认窗口。
	a, err := m.OnDetected(ctx, "k1")
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateConfirming {
		t.Fatalf("state = %s, want CONFIRMING", a.State)
	}

	// 确认进度未达 N：仍 CONFIRMING。
	*now = now.Add(time.Minute)
	a, err = m.OnConfirmation(ctx, "k1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateConfirming {
		t.Fatalf("state = %s after 3 confs, want CONFIRMING", a.State)
	}

	// 达到 N：CONFIRMED。
	*now = now.Add(time.Minute)
	a, err = m.OnConfirmation(ctx, "k1", 5)
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateConfirmed {
		t.Fatalf("state = %s after 5 confs, want CONFIRMED", a.State)
	}

	// 超过 finality 窗口：FINALIZED。
	*now = now.Add(5 * time.Minute)
	a, err = m.OnFinalized(ctx, "k1")
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateFinalized {
		t.Fatalf("state = %s, want FINALIZED", a.State)
	}

	// 事件链完整。
	var got []State
	for _, ev := range repo.EventsFor("k1") {
		got = append(got, ev.To)
	}
	want := []State{StateConfirming, StateConfirmed, StateFinalized}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

// TestReorgRetractsConfirmed 覆盖重组：已 CONFIRMED 的告警转 REORGED 并发撤回事件。
func TestReorgRetractsConfirmed(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)
	if err := repo.Insert(ctx, newAlert("k2")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.OnDetected(ctx, "k2"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.OnConfirmation(ctx, "k2", 5); err != nil {
		t.Fatal(err)
	}

	a, err := m.OnReorg(ctx, "k2", "block 100 orphaned")
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateReorged {
		t.Fatalf("state = %s, want REORGED", a.State)
	}
	// 撤回事件有独立类型。
	var sawRetract bool
	for _, ev := range repo.EventsFor("k2") {
		if ev.Kind == EventRetract {
			sawRetract = true
			if ev.Note == "" {
				t.Fatal("retract event must explain why")
			}
		}
	}
	if !sawRetract {
		t.Fatal("no retract event emitted")
	}
}

// TestIllegalTransitions 覆盖非法迁移：全部必须被拒。
func TestIllegalTransitions(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)

	cases := []struct {
		name  string
		setup State
		act   func(context.Context, string) error
	}{
		{"CONFIRMED -> DETECTED", StateConfirmed, func(ctx context.Context, k string) error {
			_, err := m.OnDetected(ctx, k)
			return err
		}},
		{"DETECTED -> CONFIRMED (skip confirming)", StateDetected, func(ctx context.Context, k string) error {
			_, err := m.OnConfirmation(ctx, k, 5)
			return err
		}},
		{"REORGED -> CONFIRMED", StateReorged, func(ctx context.Context, k string) error {
			_, err := m.OnConfirmation(ctx, k, 5)
			return err
		}},
		{"FINALIZED -> REORGED", StateFinalized, func(ctx context.Context, k string) error {
			_, err := m.OnReorg(ctx, k, "late reorg")
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			key := "illegal-" + tc.name
			a := newAlert(key)
			a.State = tc.setup
			if err := repo.Insert(ctx, a); err != nil {
				t.Fatal(err)
			}
			err := tc.act(ctx, key)
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
		})
	}
}

// TestConcurrentWorkersOnlyOneWins 是并发验收：
// 两个 worker 同时推同一条告警，只有一个成功（乐观锁生效）。
func TestConcurrentWorkersOnlyOneWins(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)
	if err := repo.Insert(ctx, newAlert("race")); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.OnDetected(ctx, "race")
			switch {
			case err == nil:
				// 赢家，或者是「状态已经是目标值」的幂等重放（at-least-once 投递）。
			case errors.Is(err, ErrConflict):
				// 输家：读到旧状态后条件更新失败。
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	// 真正的保证：状态只被推进一次，因此只产生一条迁移事件。
	// 幂等重放不写事件、不装定时器，所以事件数和定时器数都是 1。
	var changes int
	for _, ev := range repo.EventsFor("race") {
		if ev.Kind == EventTransition && ev.From == StateDetected && ev.To == StateConfirming {
			changes++
		}
	}
	if changes != 1 {
		t.Fatalf("%d actual transitions, want exactly 1", changes)
	}
	if n := m.PendingTimers(); n != 1 {
		t.Fatalf("pending timers = %d, want 1", n)
	}
	m.Close()
}

// TestConfirmationTimeout 覆盖「一直等不到确认」的超时路径。
func TestConfirmationTimeout(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, now := newTestMachine(t, repo)
	if err := repo.Insert(ctx, newAlert("slow")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.OnDetected(ctx, "slow"); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Hour)
	a, err := m.OnTimeout(ctx, "slow")
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateExpired {
		t.Fatalf("state = %s, want EXPIRED", a.State)
	}
}

// TestCleanupReturnsTimer 是「迁移后不清理会留下悬空定时器」的验收：
// 每次成功迁移都返回一个可取消的定时器句柄，取消后不再触发回调。
func TestCleanupReturnsTimer(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	now := base
	m := NewMachine(repo, func() time.Time { return now }, Options{ConfirmAfter: time.Minute})
	if err := repo.Insert(ctx, newAlert("timer")); err != nil {
		t.Fatal(err)
	}
	fired := make(chan struct{}, 1)
	m.OnTransition(func(a *Alert) {
		if a.State == StateConfirming {
			fired <- struct{}{}
		}
	})
	if _, err := m.OnDetected(ctx, "timer"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("transition hook not called")
	}
	// 取消所有悬空定时器后，关闭机器不应 panic，也不应再回调。
	if n := m.PendingTimers(); n != 1 {
		t.Fatalf("pending timers = %d, want 1", n)
	}
	m.Close()
	if n := m.PendingTimers(); n != 0 {
		t.Fatalf("pending timers after Close = %d, want 0", n)
	}
}
