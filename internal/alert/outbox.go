// 本文件是 Transactional Outbox 派发器。
//
// # 解决什么问题
//
// 「写库」和「发告警」是两个系统，不可能在一个事务里：
//
//	BEGIN; INSERT alert; COMMIT;  然后 sendToSlack()   ← 中间崩溃 = 告警丢失
//	sendToSlack(); BEGIN; INSERT; COMMIT;              ← 发完崩溃 = 重复且库里没记录
//
// Outbox 模式：发消息的意图和业务数据在同一个本地事务里落库（outbox 表），
// 再由独立派发器读表、发送、标记已发。业务事务保持原子，
// 投递变成至少一次（at-least-once），重复由接收方的幂等键吸收。
//
// # 为什么是「至少一次」而不是「恰好一次」
//
// 发送和「标记已发」不可能原子：发送成功、标记前崩溃 → 重启后重发。
// 恰好一次只能靠接收方去重（Slack 用 thread key，邮件用 Message-ID）。
// 我们的责任是：幂等键稳定、重试不改变内容、重复可被识别。
//
// # 多 worker 抢同一行：SKIP LOCKED + 租约
//
//	UPDATE ... SET locked_until = now() + lease
//	WHERE id IN (SELECT id FROM outbox WHERE status='pending'
//	             AND next_attempt_at <= now()
//	             AND (locked_until IS NULL OR locked_until < now())
//	             ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED)
//	RETURNING *
//
// SKIP LOCKED 让每个 worker 拿到不同的行、不排队等锁；租约兜住
// 「worker 拿到行之后崩溃」：租约过期后别的 worker 可以接手。
//
// # 有上限的指数退避
//
// 失败后 next_attempt_at = now() + base * 2^attempts（封顶 max）。
// 无上限退避在长故障后会变成几小时的等待；有上限 + 死信阈值更好运维：
// 超过 max_attempts 改为 status='dead'，人工介入，而不是无限重试拖垮队列。
package alert

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// OutboxMessage 是 outbox 表的一行。
type OutboxMessage struct {
	ID             int64
	AggregateID    string
	Kind           string
	IdempotencyKey string
	Payload        []byte
	Attempts       int
	CreatedAt      time.Time
}

// OutboxStore 是派发器需要的持久化能力。
type OutboxStore interface {
	// Claim 原子地取走最多 n 条待发送消息（SKIP LOCKED + 租约），并累加 attempts。
	Claim(ctx context.Context, worker string, n int, lease time.Duration) ([]OutboxMessage, error)
	// MarkSent 标记已发送。
	MarkSent(ctx context.Context, id int64) error
	// Reschedule 记录失败并安排下次重试；attempts >= maxAttempts 时置为死信。
	Reschedule(ctx context.Context, id int64, attemptAt time.Time, lastErr string, dead bool) error
}

// Sender 是发送通道（T8.4 的 dispatch 实现它）。
type Sender interface {
	// Send 发送一条消息。返回 error 表示可重试失败；
	// 返回 ErrPermanent 表示重试无意义（立即进死信）。
	Send(ctx context.Context, kind string, payload []byte, idempotencyKey string) error
}

// ErrPermanent 表示不可重试的发送失败。
var ErrPermanent = errors.New("alert: permanent send failure")

// DispatcherConfig 是派发器参数。
type DispatcherConfig struct {
	// Workers 是并发派发的数量。
	Workers int
	// BatchSize 是每个 worker 一次取多少条。
	BatchSize int
	// Lease 是认领租约（worker 崩溃后多久可被接手）。
	Lease time.Duration
	// BaseBackoff / MaxBackoff 控制重试间隔。
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	// MaxAttempts 是死信阈值。
	MaxAttempts int
	// PollInterval 是没有待发消息时的轮询间隔。
	PollInterval time.Duration
	// WorkerName 是租约持有者标识。
	WorkerName string
	// Now 是时钟，默认 time.Now。测试可注入假时钟，
	// 与内存 outbox 的时钟保持一致（否则重试时间会落在"未来"）。
	Now func() time.Time
	// Logger 可选。
	Logger *slog.Logger
}

// withDefaults 填默认值。
func (c DispatcherConfig) withDefaults() DispatcherConfig {
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 20
	}
	if c.Lease <= 0 {
		c.Lease = 30 * time.Second
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = time.Second
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 5 * time.Minute
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 10
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.WorkerName == "" {
		c.WorkerName = "dispatcher"
	}
	return c
}

// Dispatcher 是 outbox 派发器。
type Dispatcher struct {
	store  OutboxStore
	sender Sender
	cfg    DispatcherConfig
	log    *slog.Logger
	now    func() time.Time

	sent    atomic.Int64
	failed  atomic.Int64
	dead    atomic.Int64
	retried atomic.Int64
}

// NewDispatcher 构造派发器。
func NewDispatcher(store OutboxStore, sender Sender, cfg DispatcherConfig) *Dispatcher {
	cfg = cfg.withDefaults()
	d := &Dispatcher{store: store, sender: sender, cfg: cfg, log: cfg.Logger, now: time.Now}
	if cfg.Now != nil {
		d.now = cfg.Now
	}
	return d
}

// Stats 是一次派发周期的统计。
type Stats struct {
	Sent    int
	Failed  int
	Dead    int
	Retried int
}

// Run 持续派发直到 ctx 取消。
func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		st, err := d.DispatchOnce(ctx)
		if err != nil {
			// 存储层错误：退避后重试，不退出（除非 ctx 取消）。
			if !sleepCtx(ctx, d.cfg.PollInterval) {
				return ctx.Err()
			}
			continue
		}
		if st.Sent == 0 && st.Retried == 0 && st.Dead == 0 {
			if !sleepCtx(ctx, d.cfg.PollInterval) {
				return ctx.Err()
			}
		}
	}
}

// DispatchOnce 跑一轮：N 个 worker 各认领一批、发送、标记。返回本轮统计。
func (d *Dispatcher) DispatchOnce(ctx context.Context) (Stats, error) {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total Stats
		errs  []error
	)
	for w := 0; w < d.cfg.Workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			name := fmt.Sprintf("%s-%d", d.cfg.WorkerName, worker)
			st, err := d.drain(ctx, name)
			mu.Lock()
			defer mu.Unlock()
			total.Sent += st.Sent
			total.Failed += st.Failed
			total.Dead += st.Dead
			total.Retried += st.Retried
			if err != nil {
				errs = append(errs, err)
			}
		}(w)
	}
	wg.Wait()

	d.sent.Add(int64(total.Sent))
	d.failed.Add(int64(total.Failed))
	d.dead.Add(int64(total.Dead))
	d.retried.Add(int64(total.Retried))

	return total, errors.Join(errs...)
}

// Counters 返回累计计数（指标用）。
func (d *Dispatcher) Counters() (sent, failed, dead, retried int64) {
	return d.sent.Load(), d.failed.Load(), d.dead.Load(), d.retried.Load()
}

// drain 让一个 worker 认领一批并处理。
func (d *Dispatcher) drain(ctx context.Context, worker string) (Stats, error) {
	var st Stats
	msgs, err := d.store.Claim(ctx, worker, d.cfg.BatchSize, d.cfg.Lease)
	if err != nil {
		return st, err
	}
	for _, m := range msgs {
		if err := ctx.Err(); err != nil {
			return st, err
		}
		err := d.sender.Send(ctx, m.Kind, m.Payload, m.IdempotencyKey)
		switch {
		case err == nil:
			if err := d.store.MarkSent(ctx, m.ID); err != nil {
				return st, err
			}
			st.Sent++
		case errors.Is(err, ErrPermanent):
			if err := d.store.Reschedule(ctx, m.ID, d.now(), err.Error(), true); err != nil {
				return st, err
			}
			st.Dead++
			d.logWarn("outbox: message dead", "id", m.ID, "kind", m.Kind, "err", err.Error())
		default:
			// Claim 已经把本次尝试计入 Attempts，这里不再 +1，
			// 否则死信阈值会比配置早一轮触发。
			attempts := m.Attempts
			dead := attempts >= d.cfg.MaxAttempts
			at := d.now().Add(d.backoff(attempts))
			if dead {
				at = d.now()
			}
			if err := d.store.Reschedule(ctx, m.ID, at, err.Error(), dead); err != nil {
				return st, err
			}
			if dead {
				st.Dead++
				d.logWarn("outbox: message dead after max attempts", "id", m.ID, "attempts", attempts)
			} else {
				st.Retried++
			}
		}
	}
	return st, nil
}

// backoff 计算第 n 次失败后的等待：base * 2^(n-1)，封顶 max。
func (d *Dispatcher) backoff(n int) time.Duration {
	if n <= 0 {
		n = 1
	}
	// 先封顶指数，避免移位溢出。
	const maxShift = 20
	shift := n - 1
	if shift > maxShift {
		shift = maxShift
	}
	dur := d.cfg.BaseBackoff << uint(shift)
	if dur <= 0 || dur > d.cfg.MaxBackoff {
		return d.cfg.MaxBackoff
	}
	return dur
}

// sleepCtx 等待 d 或其取消。返回 false 表示 ctx 已取消。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (d *Dispatcher) logWarn(msg string, args ...any) {
	if d.log != nil {
		d.log.Warn(msg, args...)
	}
}
