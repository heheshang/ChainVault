// Package alert 提供告警的状态机、Transactional Outbox 与多通道路由。
//
// 状态机负责回答「这条告警现在可信到什么程度」，Outbox 负责「消息一定能发出去」。
// 两者共同的前提是：状态迁移与事件落库必须在同一个事务里完成，
// 因此 Repo 接口只暴露一个 Transit 方法，而不是让调用方自己拼两步。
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

// transitions 是合法迁移表；不在表里的一律拒绝。
//
//	DETECTED   → CONFIRMING | REORGED
//	CONFIRMING → CONFIRMED  | EXPIRED | REORGED
//	CONFIRMED  → FINALIZED  | REORGED
//	EXPIRED    → CONFIRMED  | REORGED   （对账后可能补确认，也可能撤回）
//	FINALIZED / REORGED 是终态；同一 dedup_key 不复活，新交易走新 key。
var transitions = map[State][]State{
	StateDetected:   {StateConfirming, StateReorged},
	StateConfirming: {StateConfirmed, StateExpired, StateReorged},
	StateConfirmed:  {StateFinalized, StateReorged},
	StateFinalized:  {},
	StateReorged:    {},
	StateExpired:    {StateReorged, StateConfirmed},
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

// Terminal 报告状态是否已终结（不再接受迁移）。
func (s State) Terminal() bool { return len(transitions[s]) == 0 }

// 告警相关错误。
var (
	// ErrNotFound 表示告警不存在。
	ErrNotFound = errors.New("alert: not found")
	// ErrDuplicate 表示 dedup_key 已存在。
	ErrDuplicate = errors.New("alert: duplicate dedup key")
	// ErrIllegalTransition 表示状态迁移非法。
	ErrIllegalTransition = errors.New("alert: illegal state transition")
	// ErrConflict 表示乐观锁失败：另一个 worker 先改了状态。
	ErrConflict = errors.New("alert: state changed by another worker")
	// ErrClosed 表示状态机已关闭。
	ErrClosed = errors.New("alert: machine is closed")
)

// Alert 是一条告警。
type Alert struct {
	DedupKey string
	Address  string
	TxHash   string
	Amount   string
	// BlockNumber 是产生告警的区块高度（确认数 = head - BlockNumber + 1）。
	BlockNumber uint64
	// BlockHash 是该高度的区块哈希，用于判断这条告警是不是还在主链上。
	//
	// 只记高度是不够的：重组后同一高度会有一个新块，
	// 「高度还在」不代表「我们告警的那笔转账还在」。
	BlockHash string
	State     State
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EventKind 是事件类型。
type EventKind string

const (
	// EventTransition 状态迁移。
	EventTransition EventKind = "transition"
	// EventRetract 撤回（重组时主动通知收到过原告警的人）。
	EventRetract EventKind = "retract"
)

// Event 是一条状态事件（落 alert_events，并由 outbox 投递）。
type Event struct {
	DedupKey string
	Kind     EventKind
	From     State
	To       State
	Note     string
	At       time.Time
}

// Repo 是状态机需要的持久化能力。
//
// Transit 把「条件更新」与「写迁移事件」绑成一个原子操作，
// 因为分开做会出现「状态改了但事件没写」的窗口 —— 那条告警就再也
// 不会被投递，也不会出现在审计里。
type Repo interface {
	// Insert 新建告警（dedup_key 唯一）。
	Insert(ctx context.Context, a *Alert) error
	// Get 读取告警。
	Get(ctx context.Context, dedupKey string) (*Alert, error)
	// Transit 仅当当前状态为 from 时改为 to，并在同一事务里写事件。
	// 返回 false 表示状态已被别人改走（不是错误）。
	Transit(ctx context.Context, dedupKey string, from, to State, ev Event) (bool, error)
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

func (o Options) withDefaults() Options {
	if o.MaxConfirm == 0 {
		o.MaxConfirm = 12
	}
	if o.ConfirmAfter <= 0 {
		o.ConfirmAfter = 2 * time.Minute
	}
	if o.FinalAfter <= 0 {
		o.FinalAfter = 10 * time.Minute
	}
	return o
}

// Timer 是一个可取消的定时器句柄。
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
// 并发安全：状态本身靠 Repo 的条件更新保证，本对象只持有定时器表与回调。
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
	return &Machine{repo: repo, now: now, opts: opts.withDefaults(), timers: map[string]*Timer{}}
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

// Detected 登记一条新告警并立即启动确认窗口（DETECTED → CONFIRMING）。
//
// 重复登记（dedup_key 已存在）不是错误：实时流与补扫会重复投递同一笔转账，
// 调用方不该为此写去重逻辑。返回的 Alert 是库里已有的那条。
func (m *Machine) Detected(ctx context.Context, a *Alert) (*Alert, error) {
	a.State = StateDetected
	if a.CreatedAt.IsZero() {
		a.CreatedAt = m.now()
	}
	a.UpdatedAt = a.CreatedAt
	switch err := m.repo.Insert(ctx, a); {
	case err == nil:
	case errors.Is(err, ErrDuplicate):
		existing, getErr := m.repo.Get(ctx, a.DedupKey)
		if getErr != nil {
			return nil, getErr
		}
		if existing.State == StateDetected {
			// 落库与推进之间崩溃：补上推进，仍然幂等。
			return m.move(ctx, a.DedupKey, StateConfirming, "confirmation window started")
		}
		return existing, nil
	default:
		return nil, err
	}
	return m.move(ctx, a.DedupKey, StateConfirming, "confirmation window started")
}

// OnConfirmation 处理确认数更新：达到 N 才 CONFIRMING → CONFIRMED。
func (m *Machine) OnConfirmation(ctx context.Context, dedupKey string, confs uint64) (*Alert, error) {
	if confs < m.opts.MaxConfirm {
		return m.repo.Get(ctx, dedupKey)
	}
	return m.move(ctx, dedupKey, StateConfirmed,
		fmt.Sprintf("%d confirmations >= %d", confs, m.opts.MaxConfirm))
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

// move 执行一次迁移：校验合法性 → 条件更新（同事务写事件）→ 换定时器 → 回调。
func (m *Machine) move(ctx context.Context, dedupKey string, to State, note string) (*Alert, error) {
	if m.isClosed() {
		return nil, ErrClosed
	}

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

	now := m.now()
	ev := Event{DedupKey: dedupKey, Kind: EventTransition, From: from, To: to, Note: note, At: now}
	if to == StateReorged {
		// 撤回是独立消息：已经有人基于原告警行动过，必须主动通知他们。
		ev.Kind = EventRetract
	}
	ok, err := m.repo.Transit(ctx, dedupKey, from, to, ev)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s -> %s", ErrConflict, from, to)
	}

	m.rearm(dedupKey, to)

	updated := *cur
	updated.State = to
	updated.UpdatedAt = now
	for _, fn := range m.hooksSnapshot() {
		fn(&updated)
	}
	return &updated, nil
}

// rearm 清理旧定时器并为进入的中间状态装一个新定时器。
func (m *Machine) rearm(dedupKey string, to State) {
	m.mu.Lock()
	if old := m.timers[dedupKey]; old != nil {
		old.Stop()
		delete(m.timers, dedupKey)
	}
	var tm *Timer
	if to == StateConfirming || to == StateConfirmed {
		tm = &Timer{cancel: make(chan struct{})}
		m.timers[dedupKey] = tm
	}
	m.mu.Unlock()

	if tm != nil {
		go m.arm(tm, dedupKey, to)
	}
}

// arm 在定时器到点时触发超时迁移。
//
// 超时路径尽力而为：失败由对账兜底，不在这里重试（重试会掩盖真正的问题）。
func (m *Machine) arm(tm *Timer, dedupKey string, from State) {
	d := m.opts.ConfirmAfter
	if from == StateConfirmed {
		d = m.opts.FinalAfter
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-tm.cancel:
		return
	case <-t.C:
	}

	// 超时迁移失败（竞争、已关闭）不在这里重试：对账循环会兜底。
	ctx := context.Background()
	switch from {
	case StateConfirming:
		_, _ = m.OnTimeout(ctx, dedupKey)
	case StateConfirmed:
		_, _ = m.OnFinalized(ctx, dedupKey)
	}
}

func (m *Machine) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

func (m *Machine) hooksSnapshot() []func(*Alert) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]func(*Alert){}, m.hooks...)
}
