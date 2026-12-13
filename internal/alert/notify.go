package alert

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// 本文件是状态机与 outbox 的唯一交汇点。
//
// 依赖方向：state.go 不知道 outbox 存在，dispatch.go 不知道状态机存在。
// 两边各自只需理解自己的语义，接线只发生在这里。
//
// 消息在【状态迁移的同一个事务】里入队，因此不存在「状态改了但没发」：
// 要么两者一起提交，要么一起回滚。派发器只负责把已入队的消息发出去，
// 不需要反查 alert_events 去猜「哪条迁移还没发」。

// SeverityOf 把迁移目标状态映射成严重度。
//
// 唯一判据是「收到的人要不要立刻行动」：
//
//	REORGED    → critical（原告警已发出，必须马上撤回，收件人可能已经转账）
//	CONFIRMED  → warning （大额转账已确认）
//	FINALIZED  → info    （可以归档，不需要人动手）
//	EXPIRED    → warning （状态未知，需要人工对账）
func SeverityOf(to State) Severity {
	switch to {
	case StateReorged:
		return SeverityCritical
	case StateConfirmed, StateExpired:
		return SeverityWarning
	default:
		return SeverityInfo
	}
}

// IdempotencyKeyOf 是迁移事件的幂等键（同一告警的同一目标状态只发一条）。
func IdempotencyKeyOf(ev Event) string {
	return "alert:" + ev.DedupKey + ":" + string(ev.To)
}

// MessageFromEvent 把一次迁移翻译成一条可投递的消息。
func MessageFromEvent(a *Alert, ev Event) Message {
	title := fmt.Sprintf("transfer %s -> %s", ev.From, ev.To)
	if ev.Kind == EventRetract {
		title = "REORGED: " + title
	}
	fields := map[string]string{
		"dedup_key": a.DedupKey,
		"address":   a.Address,
		"tx_hash":   a.TxHash,
		"amount":    a.Amount,
		"state":     string(ev.To),
		"block":     fmt.Sprint(a.BlockNumber),
	}
	if ev.Note != "" {
		fields["note"] = ev.Note
	}
	return Message{
		IdempotencyKey: IdempotencyKeyOf(ev),
		Severity:       SeverityOf(ev.To),
		Title:          title,
		Body: fmt.Sprintf("address %s tx %s amount %s state %s",
			a.Address, a.TxHash, a.Amount, ev.To),
		Fields: fields,
		At:     ev.At,
	}
}

// OutboxNotifier 返回可直接交给 PgRepo.WithOutbox 的钩子。
//
// 钩子只拿到事件，正文需要读一次 alerts —— 此刻该行刚被本事务更新过，
// 读到的一定是新状态，不会有一致性问题（这也是它必须在事务内读的原因）。
func OutboxNotifier() func(ctx context.Context, tx pgx.Tx, ev Event) error {
	return func(ctx context.Context, tx pgx.Tx, ev Event) error {
		var a Alert
		err := tx.QueryRow(ctx, `
			SELECT dedup_key, address, tx_hash, amount::text, block_number, state
			FROM alerts WHERE dedup_key = $1`, ev.DedupKey).
			Scan(&a.DedupKey, &a.Address, &a.TxHash, &a.Amount, &a.BlockNumber, &a.State)
		if err != nil {
			return fmt.Errorf("load alert %q: %w", ev.DedupKey, err)
		}
		payload, err := json.Marshal(MessageFromEvent(&a, ev))
		if err != nil {
			return fmt.Errorf("marshal alert message: %w", err)
		}
		return Enqueue(ctx, tx, "alert", a.DedupKey, IdempotencyKeyOf(ev), payload)
	}
}
