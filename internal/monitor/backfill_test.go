package monitor

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/kiven/chain/vault/internal/chain"
)

// TestMakeDedupKeyIncludesLogIndex 是去重键的回归测试。
//
// 旧实现把 logIndex 写死成 0，导致同一笔交易里的多条 Transfer 日志
// （批量转账）被压成一条，金额静默少算。
func TestMakeDedupKeyIncludesLogIndex(t *testing.T) {
	h := chain.Hash("0xABC")
	if MakeDedupKey(h, 0) == MakeDedupKey(h, 1) {
		t.Fatal("dedup keys for different log indexes must differ")
	}
	// 哈希大小写必须归一化，否则同一笔交易会被当成两笔。
	if MakeDedupKey("0xABC", 3) != MakeDedupKey("0xabc", 3) {
		t.Fatal("dedup key must normalize hash case")
	}
}

// TestDedupSetIsBounded 验证去重表有容量上限（长驻进程不能无限增长）。
func TestDedupSetIsBounded(t *testing.T) {
	d := newDedupSet(3)
	for i := 0; i < 100; i++ {
		d.Seen(DedupKey(string(rune('a' + i%20))))
	}
	if n := d.Len(); n > 3 {
		t.Fatalf("dedup size = %d, want <= 3", n)
	}
}

// TestBackfillSlicesByMaxRange 验证补扫按 MaxRange 分片，并推进游标。
func TestBackfillSlicesByMaxRange(t *testing.T) {
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Ok[uint64](250)},
		nil,
		[]chain.Step[[]chain.Transfer]{
			chain.Ok([]chain.Transfer{transfer("0x1", "0x2", 10, 51, 0)}),
			chain.Ok([]chain.Transfer{transfer("0x1", "0x2", 20, 151, 0)}),
			chain.Ok([]chain.Transfer{transfer("0x1", "0x2", 30, 250, 0)}),
		},
	)
	b := NewBackfiller(fake, BackfillConfig{MaxRange: 100})

	got, err := b.Backfill(context.Background(), chain.TransferQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("transfers = %d, want 3", len(got))
	}
	if b.LastProcessed() != 250 {
		t.Fatalf("last processed = %d, want 250", b.LastProcessed())
	}
	calls := fake.Calls()
	var chunks []chain.TransferQuery
	for _, c := range calls {
		if c.Method == "Transfers" {
			chunks = append(chunks, c.Query)
		}
	}
	if len(chunks) != 3 {
		t.Fatalf("transfer calls = %d, want 3 chunks", len(chunks))
	}
	wantRanges := [][2]uint64{{1, 100}, {101, 200}, {201, 250}}
	for i, q := range chunks {
		if q.FromBlock != wantRanges[i][0] || q.ToBlock != wantRanges[i][1] {
			t.Fatalf("chunk %d = [%d..%d], want [%d..%d]", i,
				q.FromBlock, q.ToBlock, wantRanges[i][0], wantRanges[i][1])
		}
	}
}

// TestBackfillDedupesAgainstSubscription 验证补扫与订阅重叠的事件只出现一次。
func TestBackfillDedupesAgainstSubscription(t *testing.T) {
	overlap := transfer("0x1", "0x2", 10, 5, 0)
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Ok[uint64](6)},
		nil,
		[]chain.Step[[]chain.Transfer]{chain.Ok([]chain.Transfer{overlap, transfer("0x1", "0x2", 20, 6, 0)})},
	)
	b := NewBackfiller(fake, BackfillConfig{MaxRange: 100})

	// 订阅侧先看到过这条事件。
	if b.MarkSeen(overlap) {
		t.Fatal("first MarkSeen must report not-seen")
	}

	got, err := b.Backfill(context.Background(), chain.TransferQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Block != 6 {
		t.Fatalf("backfill = %v, want only the block-6 transfer", got)
	}
}

// TestBackfillDoesNotAdvanceOnError 验证失败不推进游标（下次从同一块重来）。
func TestBackfillDoesNotAdvanceOnError(t *testing.T) {
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Ok[uint64](10)},
		nil,
		[]chain.Step[[]chain.Transfer]{chain.Fail[[]chain.Transfer](chain.ErrFakeUnavailable)},
	)
	b := NewBackfiller(fake, BackfillConfig{MaxRange: 100})

	if _, err := b.Backfill(context.Background(), chain.TransferQuery{}); err == nil {
		t.Fatal("expected error")
	} else if !errors.Is(err, chain.ErrFakeUnavailable) {
		t.Fatalf("err = %v, want it to wrap ErrFakeUnavailable", err)
	}
	if b.LastProcessed() != 0 {
		t.Fatalf("last processed = %d, want 0 (cursor must not advance on failure)", b.LastProcessed())
	}
}

// TestBackfillNoOpWhenCaughtUp 验证追平链头时不发日志请求。
func TestBackfillNoOpWhenCaughtUp(t *testing.T) {
	fake := chain.NewFake([]chain.Step[uint64]{chain.Ok[uint64](5)}, nil, nil)
	b := NewBackfiller(fake, BackfillConfig{MaxRange: 100})
	b.SetLastProcessed(5)

	got, err := b.Backfill(context.Background(), chain.TransferQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("transfers = %d, want 0", len(got))
	}
	if n := fake.TransfersCalls(); n != 0 {
		t.Fatalf("transfers calls = %d, want 0 when caught up", n)
	}
}

// TestBackfillerFiltersAmount 确保 MinAmount 交给链侧（早过滤）后仍然生效。
func TestBackfillerFiltersAmount(t *testing.T) {
	small := transfer("0x1", "0x2", 1, 2, 0)
	large := transfer("0x1", "0x2", 1000, 3, 0)
	fake := chain.NewFake(
		[]chain.Step[uint64]{chain.Ok[uint64](3)},
		nil,
		[]chain.Step[[]chain.Transfer]{chain.Ok([]chain.Transfer{small, large})},
	)
	b := NewBackfiller(fake, BackfillConfig{MaxRange: 100})
	q := chain.TransferQuery{MinAmount: new(big.Int).SetUint64(1000)}

	got, err := b.Backfill(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	// fake 不实现金额过滤，这里验证的是查询条件确实被透传。
	var sent *chain.TransferQuery
	for _, c := range fake.Calls() {
		if c.Method == "Transfers" {
			q := c.Query
			sent = &q
			break
		}
	}
	if sent == nil {
		t.Fatal("no transfers call recorded")
	}
	if sent.MinAmount == nil || sent.MinAmount.Int64() != 1000 {
		t.Fatalf("min amount not passed to source: %+v", sent.MinAmount)
	}
	if len(got) != 2 {
		t.Fatalf("transfers = %d, want 2 (filtering is the source's job)", len(got))
	}
}
