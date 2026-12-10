// 本文件是风控的 PostgreSQL 留痕（蓝图 T7.3 的 risk_events 表）。
//
// 表结构见 migrations/0003_risk_events.up.sql。设计要点：
//
//   - 追加写（append-only）：只 INSERT，不 UPDATE / DELETE。
//     风控事件是审计证据，能改就不是证据。
//   - review_state 单独一列，人工复核只改这一列，不动原始参数。
//     「当时参数是什么」永远可复原。
//   - params 用 JSONB 存原始请求快照，字段扩展不需要改表。
package risk

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresRecorder 把 Event 写入 risk_events。
type PostgresRecorder struct {
	pool *pgxpool.Pool
}

// NewPostgresRecorder 构造 PostgresRecorder。
func NewPostgresRecorder(pool *pgxpool.Pool) *PostgresRecorder {
	return &PostgresRecorder{pool: pool}
}

// Record 实现 Recorder。
func (r *PostgresRecorder) Record(ctx context.Context, ev Event) error {
	params, err := json.Marshal(map[string]string{
		"account": ev.Account,
		"to":      ev.To,
		"asset":   ev.Asset,
		"amount":  ev.Amount,
	})
	if err != nil {
		return fmt.Errorf("risk: marshal params: %w", err)
	}
	const q = `INSERT INTO risk_events
	             (request_id, account, to_addr, asset, amount, allow, hit_rule, reason, params, created_at)
	           VALUES ($1, $2, $3, $4, $5::numeric, $6, $7, $8, $9::jsonb, $10)`
	if _, err := r.pool.Exec(ctx, q,
		ev.RequestID, ev.Account, ev.To, ev.Asset, ev.Amount, ev.Allow, ev.HitRule, ev.Reason, params, ev.At,
	); err != nil {
		return fmt.Errorf("risk: insert risk_event: %w", err)
	}
	return nil
}

// ReviewState 是人工复核状态。
type ReviewState string

const (
	// ReviewPending 等待复核。
	ReviewPending ReviewState = "pending"
	// ReviewApproved 人工确认是误报 / 已授权。
	ReviewApproved ReviewState = "approved"
	// ReviewRejected 人工确认真实风险。
	ReviewRejected ReviewState = "rejected"
)

// ReviewEvent 设置一条事件的复核状态（只改 review_state 与复核备注）。
//
// 返回 error 表示该 request_id 不存在或状态已是终态。
func (r *PostgresRecorder) ReviewEvent(ctx context.Context, requestID string, state ReviewState, note string) error {
	const q = `UPDATE risk_events
	           SET review_state = $2, review_note = $3, reviewed_at = now()
	           WHERE request_id = $1 AND review_state = 'pending'`
	tag, err := r.pool.Exec(ctx, q, requestID, string(state), note)
	if err != nil {
		return fmt.Errorf("risk: review event %q: %w", requestID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("risk: event %q not found or already reviewed", requestID)
	}
	return nil
}

// ListPending 返回等待复核的事件（按时间正序）。
func (r *PostgresRecorder) ListPending(ctx context.Context, limit int) ([]Event, error) {
	if limit <= 0 {
		limit = 100
	}
	const q = `SELECT request_id, account, to_addr, asset, amount::text, allow, hit_rule, reason, created_at
	           FROM risk_events WHERE review_state = 'pending'
	           ORDER BY created_at LIMIT $1`
	rows, err := r.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("risk: list pending: %w", err)
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var ev Event
		if err := rows.Scan(&ev.RequestID, &ev.Account, &ev.To, &ev.Asset, &ev.Amount,
			&ev.Allow, &ev.HitRule, &ev.Reason, &ev.At); err != nil {
			return nil, fmt.Errorf("risk: scan event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// 编译期约束。
var _ Recorder = (*PostgresRecorder)(nil)
