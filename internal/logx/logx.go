package logx

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// ============================================================
// 上下文中的 traceID
// ============================================================

// ctxKey 是私有类型，避免与其他包的 context key 冲突
type ctxKey struct{}

// WithTraceID 在 main 入口把 traceID 写入 context
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, ctxKey{}, traceID)
}

// TraceIDFrom 从 context 读取 traceID，没有则返回空串
func TraceIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(ctxKey{}).(string); ok {
		return v
	}
	return ""
}

// ============================================================
// Logger 构造
// ============================================================

// parseLevel 从 LOG_LEVEL 解析级别，非法值回退 info
func parseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// New 创建 JSON logger，级别读环境变量 LOG_LEVEL
func New() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLevel(os.Getenv("LOG_LEVEL")),
	}))
}

// WithTrace 返回带 trace_id 属性的 logger；ctx 无 traceID 时原样返回 base
func WithTrace(ctx context.Context, base *slog.Logger) *slog.Logger {
	if base == nil {
		base = New()
	}
	if id := TraceIDFrom(ctx); id != "" {
		return base.With(slog.String("trace_id", id))
	}
	return base
}

// ============================================================
// 错误日志：统一拆 err / err_type 两个字段
// ============================================================

// Error 统一错误日志。err 放错误文本，err_type 放具体类型名，其余 kv 平铺。
// 注意：kv 只应传标量（String/Int/Bool 等）或实现了 slog.LogValuer 的值，
// 不要传整个结构体指针，避免体积爆炸与泄密。
func Error(l *slog.Logger, err error, msg string, kv ...any) {
	if l == nil {
		l = New()
	}
	attrs := make([]any, 0, len(kv)+4)
	attrs = append(attrs, "err", errText(err), "err_type", errType(err))
	attrs = append(attrs, kv...)
	l.Error(msg, attrs...)
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// errType 取具体错误类型名，裁掉包路径前缀，避免日志噪音
func errType(err error) string {
	if err == nil {
		return ""
	}
	t := fmt.Sprintf("%T", err)
	if i := strings.LastIndex(t, "."); i >= 0 {
		return t[i+1:]
	}
	return t
}

// ============================================================
// 敏感类型兜底：实现 slog.LogValuer 后，即使有人 Any() 它，
// 也只会输出白名单字段，不会把私钥/助记词写进日志。
// ============================================================

// Sensitive 包装任意值，LogValue 永远输出 "[REDACTED]"。
// 用法：logx.Error(l, err, "sign failed", "account", logx.Sensitive(acct))
func Sensitive(v any) slog.LogValuer {
	return sensitiveValue{v: v}
}

type sensitiveValue struct{ v any }

func (s sensitiveValue) LogValue() slog.Value {
	return slog.StringValue("[REDACTED]")
}

// LogFields 是可选接口：类型自己决定暴露哪些字段。
// 实现了它的类型可以安全地传给日志，内部会自动展开成平铺 kv。
// 推荐在含敏感字段的 struct 上实现，避免调用方 Any() 一把梭。
type LogFields interface {
	LogFields() []any
}

// Fields 把实现了 LogFields 的值展开成平铺 kv；未实现则返回 nil。
// 调用方应显式使用标量字段，此函数只作为类型自描述的补充入口。
func Fields(v any) []any {
	if lf, ok := v.(LogFields); ok {
		return lf.LogFields()
	}
	return nil
}
