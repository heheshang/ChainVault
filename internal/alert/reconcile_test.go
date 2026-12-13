package alert

import (
	"context"
	"errors"
	"testing"
	"time"
)

// fakeChain 是对账用的链视图（可指定链头与每个高度的哈希）。
type fakeChain struct {
	head   uint64
	hashes map[uint64]string
	err    error
}

func (f *fakeChain) Head(context.Context) (uint64, error) { return f.head, f.err }

func (f *fakeChain) BlockHashAt(_ context.Context, n uint64) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	h, ok := f.hashes[n]
	if !ok {
		return "", errors.New("block not found")
	}
	return h, nil
}

// confirmStore 是 Repo + Advanceable 的内存实现。
type confirmStore struct{ *memoryRepo }

func (s confirmStore) Advanceable(ctx context.Context, limit int) ([]Alert, error) {
	return s.AdvanceableAlerts(limit), nil
}

// AdvanceableAlerts 是 memoryRepo 的只读辅助（PgRepo.Advanceable 的内存版）。
func (r *memoryRepo) AdvanceableAlerts(limit int) []Alert {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Alert
	for _, a := range r.rows {
		if len(out) == limit {
			break
		}
		if a.State == StateConfirming || a.State == StateConfirmed {
			out = append(out, *a)
		}
	}
	return out
}

// TestReconcilerConfirmsAtThreshold 覆盖「确认数够了才 CONFIRMED」。
func TestReconcilerConfirmsAtThreshold(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m := NewMachine(repo, func() time.Time { return base }, Options{MaxConfirm: 5})
	defer m.Close()

	a := &Alert{DedupKey: "r1", BlockNumber: 100, BlockHash: "0xaa"}
	if _, err := m.Detected(ctx, a); err != nil {
		t.Fatal(err)
	}

	chain := &fakeChain{head: 102, hashes: map[uint64]string{100: "0xaa"}}
	r := NewReconciler(confirmStore{repo}, chain, m, ReconcilerConfig{Finality: 64})

	if err := r.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.Get(ctx, "r1"); got.State != StateConfirming {
		t.Fatalf("state = %s after 3 confs, want CONFIRMING", got.State)
	}

	chain.head = 110 // 11 确认 > 5
	if err := r.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.Get(ctx, "r1"); got.State != StateConfirmed {
		t.Fatalf("state = %s, want CONFIRMED", got.State)
	}

	chain.head = 200 // 101 确认 > finality 64
	if err := r.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.Get(ctx, "r1"); got.State != StateFinalized {
		t.Fatalf("state = %s, want FINALIZED", got.State)
	}
}

// TestReconcilerRetractsOnHashChange 是重组的验收：
// 高度还在、哈希变了 → 告警必须撤回，而不是继续确认。
func TestReconcilerRetractsOnHashChange(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m := NewMachine(repo, func() time.Time { return base }, Options{MaxConfirm: 1})
	defer m.Close()

	a := &Alert{DedupKey: "r2", BlockNumber: 100, BlockHash: "0xaa"}
	if _, err := m.Detected(ctx, a); err != nil {
		t.Fatal(err)
	}

	chain := &fakeChain{head: 120, hashes: map[uint64]string{100: "0xbb"}} // 哈希被换掉
	r := NewReconciler(confirmStore{repo}, chain, m, ReconcilerConfig{Finality: 64})
	if err := r.Once(ctx); err != nil {
		t.Fatal(err)
	}

	got, _ := repo.Get(ctx, "r2")
	if got.State != StateReorged {
		t.Fatalf("state = %s, want REORGED", got.State)
	}
	var sawRetract bool
	for _, ev := range repo.EventsFor("r2") {
		if ev.Kind == EventRetract {
			sawRetract = true
		}
	}
	if !sawRetract {
		t.Fatal("reorg must emit a retract event")
	}
}

// TestReconcilerSkipsWhenChainUnreadable：读不到块不该误判为重组。
func TestReconcilerSkipsWhenChainUnreadable(t *testing.T) {
	ctx := context.Background()
	repo := newMemoryRepo()
	m := NewMachine(repo, func() time.Time { return base }, Options{MaxConfirm: 1})
	defer m.Close()

	a := &Alert{DedupKey: "r3", BlockNumber: 100, BlockHash: "0xaa"}
	if _, err := m.Detected(ctx, a); err != nil {
		t.Fatal(err)
	}

	chain := &fakeChain{head: 200}
	chain.err = errors.New("node down")
	r := NewReconciler(confirmStore{repo}, chain, m, ReconcilerConfig{Finality: 64})
	if err := r.Once(ctx); err == nil {
		t.Fatal("want error when chain head is unreadable")
	}
	if got, _ := repo.Get(ctx, "r3"); got.State != StateConfirming {
		t.Fatalf("state = %s, want CONFIRMING (no false reorg)", got.State)
	}
}

// TestEqualHashIgnoresCase：哈希比较不能因大小写产生假重组。
func TestEqualHashIgnoresCase(t *testing.T) {
	if !equalHash("0xABC0000000000000000000000000000000000000000000000000000000000001",
		"0xabc0000000000000000000000000000000000000000000000000000000000001") {
		t.Fatal("same hash in different case must compare equal")
	}
	if equalHash("0xaa", "0xbb") {
		t.Fatal("different hashes must not compare equal")
	}
}
