// 本文件是 T8.3 的验收测试：至少一次、幂等、租约、有上限退避、死信。
package alert

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// memoryOutbox 是带租约与 SKIP LOCKED 语义的内存 outbox。
type memoryOutbox struct {
	mu   sync.Mutex
	rows map[int64]*outboxRow
	next int64
	now  func() time.Time
}

type outboxRow struct {
	msg         OutboxMessage
	status      string // pending / sent / dead
	nextAttempt time.Time
	lockedUntil time.Time
	lockedBy    string
	lastErr     string
}

func newMemoryOutbox(now func() time.Time) *memoryOutbox {
	return &memoryOutbox{rows: map[int64]*outboxRow{}, now: now}
}

func (o *memoryOutbox) enqueue(kind, key string, payload []byte) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.next++
	o.rows[o.next] = &outboxRow{
		msg: OutboxMessage{
			ID: o.next, Kind: kind, IdempotencyKey: key, Payload: payload,
			CreatedAt: o.now(),
		},
		status:      "pending",
		nextAttempt: o.now(),
	}
	return o.next
}

// Claim 模拟 FOR UPDATE SKIP LOCKED：跳过已被租约锁住的行。
func (o *memoryOutbox) Claim(_ context.Context, worker string, n int, lease time.Duration) ([]OutboxMessage, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.now()
	var out []OutboxMessage
	for id := int64(1); id <= o.next && len(out) < n; id++ {
		r := o.rows[id]
		if r == nil || r.status != "pending" || r.nextAttempt.After(now) {
			continue
		}
		if r.lockedUntil.After(now) {
			continue // SKIP LOCKED：别人持有租约
		}
		r.lockedUntil = now.Add(lease)
		r.lockedBy = worker
		r.msg.Attempts++
		out = append(out, r.msg)
	}
	return out, nil
}

func (o *memoryOutbox) MarkSent(_ context.Context, id int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	r := o.rows[id]
	r.status = "sent"
	r.lockedUntil = time.Time{}
	return nil
}

func (o *memoryOutbox) Reschedule(_ context.Context, id int64, at time.Time, lastErr string, dead bool) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	r := o.rows[id]
	r.nextAttempt = at
	r.lastErr = lastErr
	r.lockedUntil = time.Time{}
	if dead {
		r.status = "dead"
	}
	return nil
}

func (o *memoryOutbox) snapshot() map[int64]*outboxRow {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := map[int64]*outboxRow{}
	for k, v := range o.rows {
		cp := *v
		out[k] = &cp
	}
	return out
}

// recordingSender 记录每次发送，可按调用次数注入失败。
type recordingSender struct {
	mu     sync.Mutex
	sent   []string
	failN  int // 前 failN 次失败
	perm   bool
	failed int
}

func (s *recordingSender) Send(_ context.Context, _ string, _ []byte, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed < s.failN {
		s.failed++
		if s.perm {
			return fmt.Errorf("%w: bad payload", ErrPermanent)
		}
		return errors.New("temporary network error")
	}
	s.sent = append(s.sent, key)
	return nil
}

func (s *recordingSender) sentKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.sent...)
}

// TestOutboxAtLeastOnceAndIdempotent 验证：失败后重试，幂等键不变，最终只发一次。
func TestOutboxAtLeastOnceAndIdempotent(t *testing.T) {
	now := base
	clock := func() time.Time { return now }
	ob := newMemoryOutbox(clock)
	ob.enqueue("alert", "idem-1", []byte(`{"a":1}`))

	sender := &recordingSender{failN: 2}
	d := NewDispatcher(ob, sender, DispatcherConfig{
		Workers: 1, BatchSize: 10, Lease: time.Minute,
		BaseBackoff: time.Second, MaxBackoff: time.Minute, MaxAttempts: 10,
		Now: clock,
	})

	// 第 1 轮：发送失败，安排重试。
	if _, err := d.DispatchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := sender.sentKeys(); len(got) != 0 {
		t.Fatalf("sent = %v, want none", got)
	}
	// 退避期内不会被再次认领。
	if st, _ := d.DispatchOnce(context.Background()); st.Sent != 0 {
		t.Fatalf("claimed during backoff")
	}
	// 推进时钟越过退避，连续两轮失败后再成功。
	for i := 0; i < 3; i++ {
		now = now.Add(2 * time.Minute)
		_, _ = d.DispatchOnce(context.Background())
	}
	got := sender.sentKeys()
	if len(got) != 1 || got[0] != "idem-1" {
		t.Fatalf("sent = %v, want exactly [idem-1]", got)
	}
	rows := ob.snapshot()
	if rows[1].status != "sent" {
		t.Fatalf("status = %s, want sent", rows[1].status)
	}
}

// TestOutboxLeasePreventsDoubleSend 验证两个 worker 不会同时拿到同一行。
func TestOutboxLeasePreventsDoubleSend(t *testing.T) {
	now := base
	clock := func() time.Time { return now }
	ob := newMemoryOutbox(clock)
	ob.enqueue("alert", "idem-2", nil)

	// 慢发送者：让两个 worker 在同一轮里竞争同一行。
	slow := &blockingSender{release: make(chan struct{})}
	d := NewDispatcher(ob, slow, DispatcherConfig{Workers: 8, BatchSize: 1, Lease: time.Minute})

	done := make(chan Stats, 1)
	go func() {
		st, _ := d.DispatchOnce(context.Background())
		done <- st
	}()
	time.Sleep(20 * time.Millisecond)
	close(slow.release)
	st := <-done
	if st.Sent != 1 {
		t.Fatalf("sent = %d, want 1", st.Sent)
	}
	if n := slow.calls.Load(); n != 1 {
		t.Fatalf("sender called %d times, want 1", n)
	}
}

// blockingSender 阻塞到 release 再返回。
type blockingSender struct {
	release chan struct{}
	calls   atomicInt
}

func (s *blockingSender) Send(context.Context, string, []byte, string) error {
	s.calls.Add(1)
	<-s.release
	return nil
}

// atomicInt 是最小原子计数器。
type atomicInt struct {
	mu sync.Mutex
	n  int
}

func (a *atomicInt) Add(d int) { a.mu.Lock(); a.n += d; a.mu.Unlock() }
func (a *atomicInt) Load() int { a.mu.Lock(); defer a.mu.Unlock(); return a.n }

// TestOutboxBackoffIsCapped 验证退避有上限。
func TestOutboxBackoffIsCapped(t *testing.T) {
	d := NewDispatcher(nil, nil, DispatcherConfig{BaseBackoff: time.Second, MaxBackoff: time.Minute})
	if got := d.backoff(1); got != time.Second {
		t.Fatalf("backoff(1) = %v", got)
	}
	if got := d.backoff(3); got != 4*time.Second {
		t.Fatalf("backoff(3) = %v", got)
	}
	if got := d.backoff(100); got != time.Minute {
		t.Fatalf("backoff(100) = %v, want capped at 1m", got)
	}
}

// TestOutboxDeadLetter 验证：永久错误立即死信；临时错误超过上限也死信。
func TestOutboxDeadLetter(t *testing.T) {
	now := base
	clock := func() time.Time { return now }
	ob := newMemoryOutbox(clock)
	ob.enqueue("alert", "perm", nil)

	d := NewDispatcher(ob, &recordingSender{failN: 1, perm: true}, DispatcherConfig{Workers: 1})
	if st, _ := d.DispatchOnce(context.Background()); st.Dead != 1 {
		t.Fatalf("permanent failure: dead = %d, want 1", st.Dead)
	}
	if ob.snapshot()[1].status != "dead" {
		t.Fatal("permanent failure must dead-letter immediately")
	}

	ob.enqueue("alert", "flaky", nil)
	d2 := NewDispatcher(ob, &recordingSender{failN: 100}, DispatcherConfig{Workers: 1, MaxAttempts: 3, BaseBackoff: time.Second, MaxBackoff: time.Second, Now: clock})
	for i := 0; i < 5; i++ {
		now = now.Add(time.Minute)
		_, _ = d2.DispatchOnce(context.Background())
	}
	if ob.snapshot()[2].status != "dead" {
		t.Fatalf("max attempts exceeded must dead-letter, got %s", ob.snapshot()[2].status)
	}
}

// TestDispatchSenderBridgesOutboxToChannels 验证 outbox 的 payload
// 能被 T8.4 的分发器还原成 Message 并路由到通道（T8.3 与 T8.4 的接缝）。
func TestDispatchSenderBridgesOutboxToChannels(t *testing.T) {
	hook := &fakeChannel{name: "webhook"}
	logCh := &fakeChannel{name: "log"}
	sender := DispatchSender{Routing: map[Severity][]Channel{SeverityCritical: {hook, logCh}}}

	msg := testMessage(SeverityCritical)
	payload, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.Send(context.Background(), "alert", payload, msg.IdempotencyKey); err != nil {
		t.Fatal(err)
	}
	if hook.calls != 1 || logCh.calls != 1 {
		t.Fatalf("webhook=%d log=%d, want 1 each", hook.calls, logCh.calls)
	}

	// 坏载荷是永久错误：派发器应直接死信而不是无限重试。
	err = sender.Send(context.Background(), "alert", []byte(`not json`), "k")
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("bad payload err = %v, want ErrPermanent", err)
	}
}
