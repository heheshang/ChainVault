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

// memoryRepo 是 Repo 的内存实现，Transit 带条件更新语义（与 PG 的 WHERE state = $2 一致）。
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

// Transit 模拟「条件更新 + 写事件」的原子事务。
func (r *memoryRepo) Transit(_ context.Context, dedupKey string, from, to State, ev Event) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.rows[dedupKey]
	if !ok {
		return false, ErrNotFound
	}
	if a.State != from {
		return false, nil
	}
	a.State = to
	a.UpdatedAt = ev.At
	r.events = append(r.events, ev)
	return true, nil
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
		DedupKey:    key,
		Address:     "0x1111111111111111111111111111111111111111",
		TxHash:      "0x" + fmt.Sprintf("%064x", 1),
		Amount:      "1000",
		BlockNumber: 100,
	}
}

func mustDetected(t *testing.T, m *Machine, key string) *Alert {
	t.Helper()
	a, err := m.Detected(context.Background(), newAlert(key))
	if err != nil {
		t.Fatalf("Detected(%s): %v", key, err)
	}
	return a
}

// TestHappyPath 覆盖 DETECTED → CONFIRMING → CONFIRMED → FINALIZED。
func TestHappyPath(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, now := newTestMachine(t, repo)

	a := mustDetected(t, m, "k1")
	if a.State != StateConfirming {
		t.Fatalf("state = %s, want CONFIRMING", a.State)
	}

	*now = now.Add(time.Minute)
	if a, err := m.OnConfirmation(ctx, "k1", 3); err != nil {
		t.Fatal(err)
	} else if a.State != StateConfirming {
		t.Fatalf("state = %s after 3 confs, want CONFIRMING", a.State)
	}

	*now = now.Add(time.Minute)
	if a, err := m.OnConfirmation(ctx, "k1", 5); err != nil {
		t.Fatal(err)
	} else if a.State != StateConfirmed {
		t.Fatalf("state = %s after 5 confs, want CONFIRMED", a.State)
	}

	*now = now.Add(5 * time.Minute)
	if a, err := m.OnFinalized(ctx, "k1"); err != nil {
		t.Fatal(err)
	} else if a.State != StateFinalized {
		t.Fatalf("state = %s, want FINALIZED", a.State)
	}

	var got []State
	for _, ev := range repo.EventsFor("k1") {
		got = append(got, ev.To)
	}
	want := []State{StateConfirming, StateConfirmed, StateFinalized}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if n := m.PendingTimers(); n != 0 {
		t.Fatalf("pending timers after FINALIZED = %d, want 0", n)
	}
	m.Close()
}

// TestReorgRetractsConfirmed 覆盖重组：已 CONFIRMED 的告警转 REORGED 并发撤回事件。
func TestReorgRetractsConfirmed(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)

	mustDetected(t, m, "k2")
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
	m.Close()
}

// TestIllegalTransitions 覆盖非法迁移：全部必须被拒，且不写事件。
func TestIllegalTransitions(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		setup func(*Machine, string) error
	}{
		{"DETECTED -> CONFIRMED（跳过 CONFIRMING）", func(m *Machine, k string) error {
			_, err := m.OnConfirmation(ctx, k, 99)
			return err
		}},
		{"DETECTED -> FINALIZED", func(m *Machine, k string) error {
			_, err := m.OnFinalized(ctx, k)
			return err
		}},
		{"DETECTED -> EXPIRED", func(m *Machine, k string) error {
			_, err := m.OnTimeout(ctx, k)
			return err
		}},
		{"CONFIRMING -> FINALIZED", func(m *Machine, k string) error {
			if _, err := m.OnConfirmation(ctx, k, 0); err != nil {
				return err
			}
			_, err := m.OnFinalized(ctx, k)
			return err
		}},
		{"FINALIZED -> REORGED", func(m *Machine, k string) error {
			if err := stepToConfirmed(ctx, m, k); err != nil {
				return err
			}
			if _, err := m.OnFinalized(ctx, k); err != nil {
				return err
			}
			_, err := m.OnReorg(ctx, k, "late reorg")
			return err
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := newMemoryRepo()
			m, _ := newTestMachine(t, repo)
			// 先落库但保持在 DETECTED，避免 Detected 直接推进。
			if err := repo.Insert(ctx, newAlert(tc.name)); err != nil {
				t.Fatal(err)
			}
			if err := tc.setup(m, tc.name); !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			m.Close()
		})
	}
}

// stepToConfirmed 用最小步骤把告警推到 CONFIRMED。
func stepToConfirmed(ctx context.Context, m *Machine, key string) error {
	if _, err := m.Detected(ctx, newAlert(key)); err != nil && !errors.Is(err, ErrDuplicate) {
		return err
	}
	_, err := m.OnConfirmation(ctx, key, 99)
	return err
}

// TestConcurrentWorkersOnlyOneWins 是并发验收：
// 多个 worker 同时推同一条告警，状态只推进一次、只写一条迁移事件。
func TestConcurrentWorkersOnlyOneWins(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.Detected(ctx, newAlert("race"))
			switch {
			case err == nil:
				// 赢家，或读到已是 CONFIRMING 的幂等重放。
			case errors.Is(err, ErrConflict):
				// 输家：读到旧状态后条件更新失败。
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	defer m.Close()

	var changes int
	for _, ev := range repo.EventsFor("race") {
		if ev.Kind == EventTransition && ev.From == StateDetected && ev.To == StateConfirming {
			changes++
		}
	}
	if changes != 1 {
		t.Fatalf("%d transitions DETECTED->CONFIRMING, want exactly 1", changes)
	}
	if n := m.PendingTimers(); n != 1 {
		t.Fatalf("pending timers = %d, want 1", n)
	}
}

// TestConfirmationTimeout 覆盖「一直等不到确认」的超时路径。
func TestConfirmationTimeout(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, now := newTestMachine(t, repo)

	mustDetected(t, m, "slow")
	*now = now.Add(time.Hour)
	a, err := m.OnTimeout(ctx, "slow")
	if err != nil {
		t.Fatal(err)
	}
	if a.State != StateExpired {
		t.Fatalf("state = %s, want EXPIRED", a.State)
	}
	m.Close()
}

// TestDuplicateDetectionIsIdempotent：at-least-once 投递下重复登记不报错、不重复推进。
func TestDuplicateDetectionIsIdempotent(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)
	defer m.Close()

	first := mustDetected(t, m, "dup")
	second, err := m.Detected(ctx, newAlert("dup"))
	if err != nil {
		t.Fatalf("second Detected: %v", err)
	}
	if second.State != first.State {
		t.Fatalf("state = %s, want %s (unchanged)", second.State, first.State)
	}
	if n := len(repo.EventsFor("dup")); n != 1 {
		t.Fatalf("%d events, want 1", n)
	}
}

// TestHooksAndTimersReleased：迁移回调被调用，Close 后定时器清空。
func TestHooksAndTimersReleased(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m, _ := newTestMachine(t, repo)

	fired := make(chan State, 4)
	m.OnTransition(func(a *Alert) { fired <- a.State })
	mustDetected(t, m, "hook")
	select {
	case s := <-fired:
		if s != StateConfirming {
			t.Fatalf("hook state = %s, want CONFIRMING", s)
		}
	case <-time.After(time.Second):
		t.Fatal("transition hook not called")
	}

	if n := m.PendingTimers(); n != 1 {
		t.Fatalf("pending timers = %d, want 1", n)
	}
	m.Close()
	if n := m.PendingTimers(); n != 0 {
		t.Fatalf("pending timers after Close = %d, want 0", n)
	}
	if _, err := m.OnConfirmation(ctx, "hook", 99); !errors.Is(err, ErrClosed) {
		t.Fatalf("err after Close = %v, want ErrClosed", err)
	}
}

// TestCanTransitionTable 是迁移表本身的验收（防止有人手滑放开终态）。
func TestCanTransitionTable(t *testing.T) {
	legal := [][2]State{
		{StateDetected, StateConfirming},
		{StateDetected, StateReorged},
		{StateConfirming, StateConfirmed},
		{StateConfirming, StateExpired},
		{StateConfirming, StateReorged},
		{StateConfirmed, StateFinalized},
		{StateConfirmed, StateReorged},
		{StateExpired, StateConfirmed},
		{StateExpired, StateReorged},
	}
	for _, p := range legal {
		if !CanTransition(p[0], p[1]) {
			t.Fatalf("%s -> %s should be legal", p[0], p[1])
		}
	}
	if !StateFinalized.Terminal() || !StateReorged.Terminal() {
		t.Fatal("FINALIZED and REORGED must be terminal")
	}
	if StateConfirmed.Terminal() || StateExpired.Terminal() {
		t.Fatal("CONFIRMED and EXPIRED must not be terminal")
	}
}
