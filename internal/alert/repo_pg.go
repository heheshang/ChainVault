package alert

// 本文件是 Repo 的 PostgreSQL 实现（alerts / alert_events 两张表）。
//
// 关键约束：Transit 把「条件更新状态」与「写入迁移事件」放在同一个事务里。
// 分开做会出现「状态推进了、事件没写」的窗口 —— 那条告警既不投递也不留痕，
// 而调用方看起来一切正常；顺序反过来也一样糟糕：事件写了、状态没改，
// 下游会收到一条重复的迁移通知。

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PgRepo 是 Repo 的 PostgreSQL 实现。
//
// onTransit 是可选的事务内钩子：在「状态已改、事件已写、事务未提交」
// 这个瞬间被调用，用于把告警消息写进同一事务的 outbox（见 WithOutbox）。
// 有了它，状态推进与消息入队原子 —— 不需要事后再补一次「扫描事件表入队」。
type PgRepo struct {
	pool      *pgxpool.Pool
	onTransit func(ctx context.Context, tx pgx.Tx, ev Event) error
}

// NewPgRepo 用连接池构造。
func NewPgRepo(pool *pgxpool.Pool) *PgRepo { return &PgRepo{pool: pool} }

// WithOutbox 让每次成功迁移在同一事务里追加一条 outbox 消息。
//
// 钩子失败会让整个迁移回滚：状态没有推进、消息也没有入队，
// 调用方重试是安全的（Transit 的条件更新天然幂等）。
func (r *PgRepo) WithOutbox(fn func(ctx context.Context, tx pgx.Tx, ev Event) error) *PgRepo {
	r.onTransit = fn
	return r
}

// Insert 实现 Repo。dedup_key 冲突时返回 ErrDuplicate。
func (r *PgRepo) Insert(ctx context.Context, a *Alert) error {
	const q = `
		INSERT INTO alerts (dedup_key, address, tx_hash, amount, block_number, block_hash, state, created_at, updated_at, state_updated_at)
		VALUES ($1, $2, $3, $4::numeric, $5, $6, $7, $8, $8, $8)
		ON CONFLICT (dedup_key) DO NOTHING`
	tag, err := r.pool.Exec(ctx, q,
		a.DedupKey, a.Address, a.TxHash, normalizeAmount(a.Amount),
		a.BlockNumber, a.BlockHash, string(a.State), a.CreatedAt)
	if err != nil {
		return fmt.Errorf("alert: insert %q: %w", a.DedupKey, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrDuplicate
	}
	return nil
}

// Get 实现 Repo。
func (r *PgRepo) Get(ctx context.Context, dedupKey string) (*Alert, error) {
	const q = `
		SELECT dedup_key, address, tx_hash, amount::text, block_number, block_hash, state, created_at, updated_at
		FROM alerts WHERE dedup_key = $1`
	var a Alert
	err := r.pool.QueryRow(ctx, q, dedupKey).
		Scan(&a.DedupKey, &a.Address, &a.TxHash, &a.Amount, &a.BlockNumber, &a.BlockHash, &a.State, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("alert: get %q: %w", dedupKey, err)
	}
	return &a, nil
}

// Transit 实现 Repo：条件更新 + 事件写入，同一事务。
func (r *PgRepo) Transit(ctx context.Context, dedupKey string, from, to State, ev Event) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("alert: begin transit: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	const update = `
		UPDATE alerts SET state = $3, updated_at = $4, state_updated_at = $4
		WHERE dedup_key = $1 AND state = $2`
	tag, err := tx.Exec(ctx, update, dedupKey, string(from), string(to), ev.At)
	if err != nil {
		return false, fmt.Errorf("alert: transit %q %s->%s: %w", dedupKey, from, to, err)
	}
	if tag.RowsAffected() == 0 {
		// 别人先改了：不是错误，事务里什么都没写。
		return false, nil
	}

	const insertEvent = `
		INSERT INTO alert_events (dedup_key, kind, from_state, to_state, note, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`
	if _, err := tx.Exec(ctx, insertEvent,
		ev.DedupKey, string(ev.Kind), string(ev.From), string(ev.To), ev.Note, ev.At); err != nil {
		return false, fmt.Errorf("alert: append event for %q: %w", dedupKey, err)
	}

	if r.onTransit != nil {
		if err := r.onTransit(ctx, tx, ev); err != nil {
			return false, fmt.Errorf("alert: enqueue outbox for %q: %w", dedupKey, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("alert: commit transit %q: %w", dedupKey, err)
	}
	return true, nil
}

// Events 返回某条告警的迁移历史（正序）。
func (r *PgRepo) Events(ctx context.Context, dedupKey string) ([]Event, error) {
	const q = `
		SELECT dedup_key, kind, from_state, to_state, note, created_at
		FROM alert_events WHERE dedup_key = $1 ORDER BY id`
	rows, err := r.pool.Query(ctx, q, dedupKey)
	if err != nil {
		return nil, fmt.Errorf("alert: list events %q: %w", dedupKey, err)
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var ev Event
		if err := rows.Scan(&ev.DedupKey, &ev.Kind, &ev.From, &ev.To, &ev.Note, &ev.At); err != nil {
			return nil, fmt.Errorf("alert: scan event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// ListByState 返回指定状态的告警（对账与运维用）。
func (r *PgRepo) ListByState(ctx context.Context, state State, limit int) ([]Alert, error) {
	if limit <= 0 {
		limit = 100
	}
	const q = `
		SELECT dedup_key, address, tx_hash, amount::text, block_number, block_hash, state, created_at, updated_at
		FROM alerts WHERE state = $1 ORDER BY updated_at LIMIT $2`
	rows, err := r.pool.Query(ctx, q, string(state), limit)
	if err != nil {
		return nil, fmt.Errorf("alert: list %s: %w", state, err)
	}
	defer rows.Close()

	var out []Alert
	for rows.Next() {
		var a Alert
		if err := rows.Scan(&a.DedupKey, &a.Address, &a.TxHash, &a.Amount, &a.BlockNumber, &a.BlockHash, &a.State, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, fmt.Errorf("alert: scan alert: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Advanceable 返回还能继续推进的告警（CONFIRMING 或 CONFIRMED）。
//
// 监控进程的对账循环每个 tick 调它，把确认数推给状态机。
// 之所以按状态过滤而不是扫描全表：终态告警会无限增长，
// 而只有这两类的行会随链前进改变状态。
func (r *PgRepo) Advanceable(ctx context.Context, limit int) ([]Alert, error) {
	if limit <= 0 {
		limit = 200
	}
	const q = `
		SELECT dedup_key, address, tx_hash, amount::text, block_number, block_hash, state, created_at, updated_at
		FROM alerts WHERE state IN ('CONFIRMING', 'CONFIRMED')
		ORDER BY block_number LIMIT $1`
	rows, err := r.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("alert: list advanceable: %w", err)
	}
	defer rows.Close()

	var out []Alert
	for rows.Next() {
		var a Alert
		if err := rows.Scan(&a.DedupKey, &a.Address, &a.TxHash, &a.Amount,
			&a.BlockNumber, &a.BlockHash, &a.State, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, fmt.Errorf("alert: scan alert: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// normalizeAmount 把空金额落成 0（amount 列是 NOT NULL）。
func normalizeAmount(s string) string {
	if s == "" {
		return "0"
	}
	if _, err := strconv.ParseUint(s, 10, 64); err != nil {
		// 超过 uint64 的金额是合法的（uint256），只要是纯数字就原样入库。
		for _, c := range s {
			if c < '0' || c > '9' {
				return "0"
			}
		}
	}
	return s
}

// 编译期约束。
var _ Repo = (*PgRepo)(nil)
