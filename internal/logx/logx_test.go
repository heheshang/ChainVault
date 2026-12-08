package logx_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"uuid"

	"github.com/kiven/chain/vault/internal/logx"
)

// / Account 含敏感字段，实现 LogFields 只暴露安全字段
type Account struct {
	ID         string
	Address    string
	PrivateKey string // 绝不进日志
}

func (a *Account) LogFields() []any {
	return []any{
		slog.String("account_id", a.ID),
		slog.String("address", a.Address),
	}
}

// 跑一个打印日志的小程序，输出是单行合法 JSON，jq . 能解析，含 trace_id
func TestLogx(t *testing.T) {
	logger := logx.New()

	ctx := logx.WithTraceID(context.Background(), uuid.New().String())

	logger = logx.WithTrace(ctx, logger)
	logger.Info("test", "test", "test")
	logger.Error("test", "test", "test")
	logger.Warn("test", "test", "test")
	logger.Debug("test", "test", "test")
	logger.Warn("test", "test", "test")
	// 敏感类型：即使误传整个结构体，也只输出白名单字段
	acct := &Account{ID: "u-1001", Address: "0x5aAesssssssssssssssssss", PrivateKey: "0xdeadbeef"}
	logx.Error(logger, errors.New("sign failed"), "sign error",
		logx.Fields(acct)...) // 展开为 account_id + address

	// 或者用 Sensitive 直接遮蔽
	logger.Warn("quota low", "tenant", "acme", "remain", 5,
		"acct", logx.Sensitive(acct))
}
