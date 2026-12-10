// 本文件是告警状态机（蓝图 T8.2）。
//
// # 状态与边
//
//	DETECTED ──► CONFIRMING ──► CONFIRMED ──► FINALIZED
//	   │             │              │
//	   │             ├──► EXPIRED   └──► REORGED
//	   └─────────────┴──► REORGED
//
// 每条边都必须回答两个问题（蓝图原话）：
//
//	谁触发？    CONFIRMING：检测进程发现交易后立即启动确认窗口
//	            CONFIRMED ：确认数达到 N（MaxConfirm）
//	            FINALIZED ：超过 finality 时间窗
//	            EXPIRED   ：确认窗口超时仍等不到 N 个确认
//	            REORGED   ：索引器发现该块被重组（block hash 变化）
//	触发后谁清理？  每次迁移返回一个 Timer 句柄，调用方（或状态机自身
//	            的定时器表）负责取消上一个状态的悬空定时器；Close 取消全部。
//
// # 为什么迁移必须是 DB 条件更新
//
// 两个进程（或多个 worker）可能同时看到同一条告警并尝试推进它：
//
//	UPDATE alerts SET state = $to WHERE dedup_key = $k AND state = $from
//
// 行数为 0 就说明「别人先改了」，本 worker 安静退出。没有这个 WHERE，
// 两个 worker 会各自推送一次 CONFIRMED，告警重复、撤回也重复。
// 这就是乐观锁：不锁行，只让后到的写入自然失败。
//
// # 为什么「撤回告警」是独立事件而不是给原告警打标
//
// 告警已经发出去、已经有人行动（冻结/打电话）。撤回需要【主动通知】
// 收到过原告警的人，而不是等他们下次查询时才发现状态变了。
// 独立事件（EventRetract）是一条可以走同一 outbox 投递的新消息，
// 在原告警上打标只改数据库，没人会看到。
package alert

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// State 是告警状态。
type State string

const (
	// StateDetected 刚被检测到，未开始确认。
	StateDetected State = "DETECTED"
	// StateConfirming 正在等待确认数达到 N。
	StateConfirming State = "CONFIRMING"
	// StateConfirmed 已确认（可能仍会因重组撤回）。
	StateConfirmed State = "CONFIRMED"
	// StateFinalized 已最终确认，不再撤回。
	StateFinalized State = "FINALIZED"
	// StateReorged 因重组撤回。
	StateReorged State = "REORGED"
	// StateExpired 确认窗口超时，状态未知（交给对账）。
	StateExpired State = "EXPIRED"
)

// transitions 是合法迁移表。不在表里的一律拒绝。
//
// DETECTED 可以直接到 REORGED：交易在确认前就被重组掉是最常见的情况。
var transitions = map[State][]State{
	StateDetected:   {StateConfirming, StateReorged},
	StateConfirming: {StateConfirmed, StateExpired, StateReorged},
	StateConfirmed:  {StateFinalized, StateReorged},
	StateFinalized:  {},
	StateReorged:    {},                             // 终态：同一 dedup_key 不复活，新的交易走新 key
	StateExpired:    {StateReorged, StateConfirmed}, // 对账后可能补确认，也可能撤回
}

// CanTransition 判断 from → to 是否合法。
func CanTransition(from, to State) bool {
	for _, s := range transitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// ============================================================
// 错误
// ============================================================

var (
	// ErrNotFound 表示告警不存在。
	ErrNotFound = errors.New("alert: not found")
	// ErrDuplicate 表��� dedup_key 已存在。
	ErrDuplicate = errors.New("alert: duplicate dedup key")
	// ErrIllegalTransition 表示状态迁移非法。
	ErrIllegalTransition = errors.New("alert: illegal state transition")
	// ErrConflict 表示乐观锁失败：另一个 worker 先改了状态。
	ErrConflict = errors.New("alert: state changed by another worker")
)

// ============================================================
// 模型
// ============================================================

// Alert 是一条告警。
type Alert struct {
	DedupKey  string
	Address   string
	TxHash    string
	Amount    string
	State     State
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EventKind 是事件类型。
type EventKind string

const (
	// EventTransition 状态迁移。
	EventTransition EventKind = "transition"
	// EventRetract 撤回（重组时发给收到过原告警的人）。
	EventRetract EventKind = "retract"
)

// Event 是一条状态事件（落 alerts_events / outbox）。
type Event struct {
	DedupKey string
	Kind     EventKind
	From     State
	To       State
	Note     string
	At       time.Time
}

// Repo 是状态机需要的持久化能力。
type Repo interface {
	// Insert 新建告警（dedup_key 唯一）。
	Insert(ctx context.Context, a *Alert) error
	// Transition 是条件更新：仅当当前状态为 from 时改为 to。
	// 返回 false 表示状态已被别人改走（不是错误）。
	Transition(ctx context.Context, dedupKey string, from, to State) (bool, error)
	// Get 读取告警。
	Get(ctx context.Context, dedupKey string) (*Alert, error)
	// AppendEvent 追加事件（与迁移同事务由实现保证）。
	AppendEvent(ctx context.Context, ev Event) error
}

// Options 是状态机参数。
type Options struct {
	// ConfirmAfter 是进入 CONFIRMING 后等待确认的时间窗。
	ConfirmAfter time.Duration
	// FinalAfter 是 CONFIRMED 之后到 FINALIZED 的时间窗。
	FinalAfter time.Duration
	// MaxConfirm 是「多少个确认算 CONFIRMED」。
	MaxConfirm uint64
}

// Timer 是一个可取消的定时器句柄（迁移后由调用方或 Close 清理）。
type Timer struct {
	cancel chan struct{}
	once   sync.Once
}

// Stop 取消定时器（幂等）。
func (t *Timer) Stop() {
	if t == nil {
		return
	}
	t.once.Do(func() { close(t.cancel) })
}

// Machine 是告警状态机。
//
// 并发安全：所有迁移都走 Repo 的条件更新，本对象只持有定时器表。
type Machine struct {
	repo  Repo
	now   func() time.Time
	opts  Options
	hooks []func(*Alert)

	mu     sync.Mutex
	timers map[string]*Timer
	closed bool
}

// NewMachine 构造状态机。
func NewMachine(repo Repo, now func() time.Time, opts Options) *Machine {
	if now == nil {
		now = time.Now
	}
	if opts.MaxConfirm == 0 {
		opts.MaxConfirm = 12
	}
	if opts.ConfirmAfter <= 0 {
		opts.ConfirmAfter = 2 * time.Minute
	}
	if opts.FinalAfter <= 0 {
		opts.FinalAfter = 10 * time.Minute
	}
	return &Machine{repo: repo, now: now, opts: opts, timers: map[string]*Timer{}}
}

// OnTransition 注册迁移回调（推送、指标）。
func (m *Machine) OnTransition(fn func(*Alert)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hooks = append(m.hooks, fn)
}

// PendingTimers 返回悬空定时器数（测试与指标用）。
func (m *Machine) PendingTimers() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.timers)
}

// Close 取消全部定时器并拒绝后续迁移。
func (m *Machine) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for k, tm := range m.timers {
		tm.Stop()
		delete(m.timers, k)
	}
}

// move 执行一次迁移：校验合法性 → 条件更新 → 写事件 → 清理/安装定时器 → 回调。
func (m *Machine) move(ctx context.Context, dedupKey string, to State, note string) (*Alert, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("alert: machine is closed")
	}
	m.mu.Unlock()

	cur, err := m.repo.Get(ctx, dedupKey)
	if err != nil {
		return nil, err
	}
	from := cur.State
	if from == to {
		return cur, nil // 幂等：重复事件不报错
	}
	if !CanTransition(from, to) {
		return nil, fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, from, to)
	}
	ok, err := m.repo.Transition(ctx, dedupKey, from, to)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s -> %s", ErrConflict, from, to)
	}
	now := m.now()
	ev := Event{DedupKey: dedupKey, Kind: EventTransition, From: from, To: to, Note: note, At: now}
	if to == StateReorged {
		ev.Kind = EventRetract
	}
	if err := m.repo.AppendEvent(ctx, ev); err != nil {
		return nil, err
	}

	// 清理旧定时器，装新的。
	m.mu.Lock()
	if old := m.timers[dedupKey]; old != nil {
		old.Stop()
		delete(m.timers, dedupKey)
	}
	if to == StateConfirming || to == StateConfirmed {
		tm := &Timer{cancel: make(chan struct{})}
		m.timers[dedupKey] = tm
		go m.arm(tm, dedupKey, to)
	}
	hooks := append([]func(*Alert){}, m.hooks...)
	m.mu.Unlock()

	updated := *cur
	updated.State = to
	updated.UpdatedAt = now
	for _, fn := range hooks {
		fn(&updated)
	}
	return &updated, nil
}

// arm 在定时器到点时触发超时迁移。
func (m *Machine) arm(tm *Timer, dedupKey string, from State) {
	var d time.Duration
	if from == StateConfirming {
		d = m.opts.ConfirmAfter
	} else {
		d = m.opts.FinalAfter
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-tm.cancel:
		return
	case <-t.C:
	}
	ctx := context.Background()
	var err error
	switch from {
	case StateConfirming:
		_, err = m.OnTimeout(ctx, dedupKey)
	case StateConfirmed:
		_, err = m.OnFinalized(ctx, dedupKey)
	}
	_ = err // 超时路径尽力而为，失败由对账兜底
}

// OnDetected 处理「新告警」：DETECTED → CONFIRMING。
func (m *Machine) OnDetected(ctx context.Context, dedupKey string) (*Alert, error) {
	return m.move(ctx, dedupKey, StateConfirming, "confirmation window started")
}

// OnConfirmation 处理确认数更新：达到 N 才 CONFIRMING → CONFIRMED。
func (m *Machine) OnConfirmation(ctx context.Context, dedupKey string, confs uint64) (*Alert, error) {
	if confs < m.opts.MaxConfirm {
		a, err := m.repo.Get(ctx, dedupKey)
		if err != nil {
			return nil, err
		}
		return a, nil // 还没到 N，状态不变
	}
	return m.move(ctx, dedupKey, StateConfirmed, fmt.Sprintf("%d confirmations >= %d", confs, m.opts.MaxConfirm))
}

// OnFinalized 处理最终确认：CONFIRMED → FINALIZED。
func (m *Machine) OnFinalized(ctx context.Context, dedupKey string) (*Alert, error) {
	return m.move(ctx, dedupKey, StateFinalized, "finality window passed")
}

// OnReorg 处理重组：任意非终态 → REORGED，并发撤回事件。
func (m *Machine) OnReorg(ctx context.Context, dedupKey, reason string) (*Alert, error) {
	return m.move(ctx, dedupKey, StateReorged, reason)
}

// OnTimeout 处理确认超时：CONFIRMING → EXPIRED。
func (m *Machine) OnTimeout(ctx context.Context, dedupKey string) (*Alert, error) {
	return m.move(ctx, dedupKey, StateExpired, "confirmation window timed out")
}
