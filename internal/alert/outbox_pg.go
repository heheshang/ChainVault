// 本文件是 Outbox 的 PostgreSQL 实现（蓝图 T8.3）。
//
// # SKIP LOCKED 的写法要点
//
// 认领必须是「子查询 FOR UPDATE SKIP LOCKED + 外层 UPDATE 标记租约」：
//
//	UPDATE outbox SET locked_until = now() + $lease, locked_by = $worker, attempts = attempts + 1
//	WHERE id IN (
//	    SELECT id FROM outbox
//	    WHERE status = 'pending' AND next_attempt_at <= now()
//	      AND (locked_until IS NULL OR locked_until < now())
//	    ORDER BY id LIMIT $n
//	    FOR UPDATE SKIP LOCKED
//	)
//	RETURNING id, kind, idempotency_key, payload, attempts
//
// 常见错误有两个：
//
//  1. 只在子查询里锁、外层不更新：事务一结束锁就没了，别的 worker 立刻重复认领。
//     租约（locked_until）是跨事务的锁。
//  2. 外层 UPDATE 不重新过滤租约：子查询锁住的行在 UPDATE 前可能已被别的
//     事务改掉（虽然 SKIP LOCKED 下概率低），WHERE 里再写一遍才严谨。
//
// # attempts 在认领时 +1 而不是失败时 +1
//
// worker 认领后崩溃（没机会回写失败）也必须计入尝试次数，否则一条
// 「一处理就崩溃」的毒消息会永远循环。认领即计数，崩溃的尝试也算一次。
package alert

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PgOutbox 是 OutboxStore 的 PostgreSQL 实现。
type PgOutbox struct {
	pool *pgxpool.Pool
}

// NewPgOutbox 用连接池构造。
func NewPgOutbox(pool *pgxpool.Pool) *PgOutbox { return &PgOutbox{pool: pool} }

// claimSQL 见文件头说明。
const claimSQL = `
UPDATE outbox SET
    locked_until = now() + $3::interval,
    locked_by    = $1,
    attempts     = attempts + 1
WHERE id IN (
    SELECT id FROM outbox
    WHERE status = 'pending'
      AND next_attempt_at <= now()
      AND (locked_until IS NULL OR locked_until < now())
    ORDER BY id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
RETURNING id, coalesce(aggregate_id, ''), kind, coalesce(idempotency_key, ''), payload, attempts, created_at`

// Claim 实现 OutboxStore。
func (o *PgOutbox) Claim(ctx context.Context, worker string, n int, lease time.Duration) ([]OutboxMessage, error) {
	rows, err := o.pool.Query(ctx, claimSQL, worker, n, lease.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.AggregateID, &m.Kind, &m.IdempotencyKey, &m.Payload, &m.Attempts, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// MarkSent 实现 OutboxStore。
func (o *PgOutbox) MarkSent(ctx context.Context, id int64) error {
	_, err := o.pool.Exec(ctx,
		`UPDATE outbox SET status = 'sent', sent_at = now(), locked_until = NULL, locked_by = NULL WHERE id = $1`, id)
	return err
}

// Reschedule 实现 OutboxStore。
func (o *PgOutbox) Reschedule(ctx context.Context, id int64, attemptAt time.Time, lastErr string, dead bool) error {
	status := "pending"
	if dead {
		status = "dead"
	}
	_, err := o.pool.Exec(ctx, `
		UPDATE outbox SET
		    status          = $2,
		    next_attempt_at = $3,
		    last_error      = $4,
		    locked_until    = NULL,
		    locked_by       = NULL
		WHERE id = $1`, id, status, attemptAt, lastErr)
	return err
}

// Enqueue 在调用方的事务里写入一条 outbox 消息（T8.3「业务事务里同时写 outbox」）。
//
// 参数是 pgx.Tx 而不是 *pgxpool.Pool：传 pool 进来就允许了
// 「不在事务里写 outbox」，那正是 outbox 模式要杜绝的。
//
// idempotency_key 有唯一索引：同一事件重复入队时 ON CONFLICT DO NOTHING，
// 因此重复调用是幂等的（事件已经在了，不报错）。
func Enqueue(ctx context.Context, tx pgx.Tx, kind, aggregateID, idempotencyKey string, payload []byte) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_id, kind, idempotency_key, payload, status)
		VALUES ($1, $2, $3, $4, 'pending')
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`,
		aggregateID, kind, idempotencyKey, payload)
	return err
}
