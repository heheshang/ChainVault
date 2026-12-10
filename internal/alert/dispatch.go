// 本文件是三通道告警分发（蓝图 T8.4）。
//
// # 三个通道
//
//	webhook  Slack/飞书/Discord 等 incoming webhook（HTTP POST JSON）
//	email    SMTP（一个通道，用一个激动人心的名字）
//	log      兜底通道：结构化日志（开发/演练环境，以及所有通道都失败时）
//
// # 通道选择：按严重度路由，而不是按「配了哪个就发哪个」
//
// 严重度 → 通道集合的映射是配置（Routing），默认：
//
//	critical → webhook, email, log
//	warning  → webhook, log
//	info     → log
//
// 一个通道失败不阻塞其他通道：多通道的意义就是冗余，
// 如果 webhook 挂了连邮件也不发，冗余就白做了。
// 全部通道失败才返回错误 —— 这时 outbox 会重试整条消息
// （幂等键保证已经成功的通道不会重复发）。
//
// # 为什么 webhook 要重试有限次，而邮件不重试
//
// webhook 的重试由 outbox 统一负责（失败 → Reschedule），
// 本文件内部不再叠加一层重试：两层重试相乘会让一次故障发出 N×M 条消息。
// 所以 Dispatch 只做「一次尝试」，是否重试交给调用方（outbox 的 attempts）。
//
// # 幂等
//
// 每条消息带 idempotencyKey：
//   - webhook 放进 JSON 字段与 X-Idempotency-Key 头；
//   - 邮件放进 Message-ID 头（<key@chainvault>）。
//
// 接收方据此去重，弥补「至少一次」的重复。
package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/smtp"
	"strings"
	"time"
)

// Severity 是告警严重度。
type Severity string

const (
	// SeverityInfo 信息。
	SeverityInfo Severity = "info"
	// SeverityWarning 警告。
	SeverityWarning Severity = "warning"
	// SeverityCritical 严重（需要人立即处理）。
	SeverityCritical Severity = "critical"
)

// Channel 是一个告警通道。
type Channel interface {
	// Name 返回通道名（日志与指标标签）。
	Name() string
	// Deliver 投递一条消息。返回 ErrPermanent 表示不可重试。
	Deliver(ctx context.Context, msg Message) error
}

// Message 是一条待投递的告警。
type Message struct {
	// IdempotencyKey 稳定唯一（同一告警的重试必须相同）。
	IdempotencyKey string
	// Severity 决定路由到哪些通道。
	Severity Severity
	// Title / Body 是人类可读内容。
	Title string
	Body  string
	// Fields 是附加的结构化字段（地址、金额、交易哈希）。
	Fields map[string]string
	// At 是事件时间。
	At time.Time
}

// MarshalJSON 是 webhook 的载荷格式。
func (m Message) MarshalJSON() ([]byte, error) {
	type wire struct {
		Key      string            `json:"idempotency_key"`
		Severity string            `json:"severity"`
		Title    string            `json:"title"`
		Body     string            `json:"body"`
		Fields   map[string]string `json:"fields,omitempty"`
		At       string            `json:"at"`
	}
	return json.Marshal(wire{
		Key: m.IdempotencyKey, Severity: string(m.Severity), Title: m.Title,
		Body: m.Body, Fields: m.Fields, At: m.At.UTC().Format(time.RFC3339),
	})
}

// Dispatch 按严重度把一条消息投递到所有匹配的通道。
//
// 返回的错误是【全部通道都失败】时才非 nil（部分失败只记日志）。
func Dispatch(ctx context.Context, msg Message, routing map[Severity][]Channel, log *slog.Logger) error {
	chans := routing[msg.Severity]
	if len(chans) == 0 {
		chans = routing[SeverityInfo] // 未配置的严重度落到兜底集合
	}
	if len(chans) == 0 {
		return fmt.Errorf("alert: no channel configured for severity %q", msg.Severity)
	}

	var errs []error
	ok := 0
	for _, ch := range chans {
		if err := ch.Deliver(ctx, msg); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", ch.Name(), err))
			if log != nil {
				log.Warn("alert: channel failed", "channel", ch.Name(), "key", msg.IdempotencyKey, "err", err.Error())
			}
			continue
		}
		ok++
	}
	if ok == 0 {
		return errors.Join(errs...)
	}
	return nil
}

// ============================================================
// webhook
// ============================================================

// WebhookChannel 用 HTTP POST 发 JSON。
type WebhookChannel struct {
	// URL 是 webhook 地址。
	URL string
	// Client 可选（默认 10s 超时）。
	Client *http.Client
	// NameOverride 可选。
	NameOverride string
}

// Name 实现 Channel。
func (w *WebhookChannel) Name() string {
	if w.NameOverride != "" {
		return w.NameOverride
	}
	return "webhook"
}

// Deliver 实现 Channel。
//
// 4xx（除 408/429）是不可重试错误：地址错了、被禁用了，重试一万次也一样。
// 5xx / 429 / 网络错误是可重试的。
func (w *WebhookChannel) Deliver(ctx context.Context, msg Message) error {
	if w.URL == "" {
		return fmt.Errorf("%w: empty webhook URL", ErrPermanent)
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("%w: marshal: %v", ErrPermanent, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPermanent, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Idempotency-Key", msg.IdempotencyKey)

	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err // 网络错误：可重试
	}
	defer func() { _ = resp.Body.Close() }()
	// 读完响应体才能复用连接；内容只用于错误信息。
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode >= 500:
		return fmt.Errorf("webhook: status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	default:
		return fmt.Errorf("%w: webhook status %d: %s", ErrPermanent, resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
}

// ============================================================
// email
// ============================================================

// SMTPConfig 是邮件通道配置。
type SMTPConfig struct {
	Host     string
	Port     int
	Username string
	Password string
	From     string
	To       []string
	// TLS 由 net/smtp 的 STARTTLS 协商（587）或直接 TLS 由调用方注入 Dial 实现。
}

// EmailChannel 用 SMTP 发邮件。
type EmailChannel struct {
	Config SMTPConfig
	// SendMail 可注入（测试）；nil 时用 smtp.SendMail。
	SendMail func(addr string, a smtp.Auth, from string, to []string, msg []byte) error
}

// Name 实现 Channel。
func (e *EmailChannel) Name() string { return "email" }

// Deliver 实现 Channel。
//
// 邮件是「尽力而为」：SMTP 的 5xx 是永久错误（收件人不存在），
// 4xx 是临时错误（稍后重试）。
func (e *EmailChannel) Deliver(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := e.Config
	if c.Host == "" || c.From == "" || len(c.To) == 0 {
		return fmt.Errorf("%w: incomplete smtp config", ErrPermanent)
	}
	addr := fmt.Sprintf("%s:%d", c.Host, c.Port)
	var auth smtp.Auth
	if c.Username != "" {
		auth = smtp.PlainAuth("", c.Username, c.Password, c.Host)
	}

	var buf bytes.Buffer
	fmt.Fprintf(&buf, "From: %s\r\n", c.From)
	fmt.Fprintf(&buf, "To: %s\r\n", strings.Join(c.To, ", "))
	fmt.Fprintf(&buf, "Subject: [ChainVault/%s] %s\r\n", msg.Severity, msg.Title)
	fmt.Fprintf(&buf, "Message-ID: <%s@chainvault>\r\n", msg.IdempotencyKey)
	buf.WriteString("MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n")
	buf.WriteString(msg.Body + "\r\n")
	for k, v := range msg.Fields {
		fmt.Fprintf(&buf, "%s: %s\r\n", k, v)
	}

	send := e.SendMail
	if send == nil {
		send = smtp.SendMail
	}
	err := send(addr, auth, c.From, c.To, buf.Bytes())
	if err != nil && isPermanentSMTP(err) {
		return fmt.Errorf("%w: %v", ErrPermanent, err)
	}
	return err
}

// isPermanentSMTP 判断 SMTP 错误是否 5xx（永久）。
func isPermanentSMTP(err error) bool {
	var protoErr interface{ Error() string }
	_ = protoErr
	s := err.Error()
	// net/smtp 的错误文本形如 "550 5.1.1 user unknown"。
	for code := 500; code < 600; code++ {
		if strings.HasPrefix(s, fmt.Sprintf("%d ", code)) {
			return true
		}
	}
	return false
}

// ============================================================
// log（兜底通道）
// ============================================================

// LogChannel 把告警写成结构化日志。
type LogChannel struct {
	Logger *slog.Logger
}

// Name 实现 Channel。
func (l *LogChannel) Name() string { return "log" }

// Deliver 实现 Channel。
func (l *LogChannel) Deliver(_ context.Context, msg Message) error {
	if l.Logger == nil {
		return nil
	}
	attrs := []any{
		"key", msg.IdempotencyKey,
		"severity", string(msg.Severity),
		"title", msg.Title,
		"body", msg.Body,
	}
	for k, v := range msg.Fields {
		attrs = append(attrs, k, v)
	}
	l.Logger.Info("alert", attrs...)
	return nil
}

// DefaultRouting 是默认的严重度 → 通道映射。
func DefaultRouting(webhook, email, logCh Channel) map[Severity][]Channel {
	r := map[Severity][]Channel{}
	var crit, warn, info []Channel
	if webhook != nil {
		crit = append(crit, webhook)
		warn = append(warn, webhook)
	}
	if email != nil {
		crit = append(crit, email)
	}
	if logCh != nil {
		crit = append(crit, logCh)
		warn = append(warn, logCh)
		info = append(info, logCh)
	}
	if len(crit) > 0 {
		r[SeverityCritical] = crit
	}
	if len(warn) > 0 {
		r[SeverityWarning] = warn
	}
	if len(info) > 0 {
		r[SeverityInfo] = info
	}
	return r
}

// DispatchSender 把 T8.4 的分发包装成 T8.3 的 Sender：
// outbox 里存的是 Message 的 JSON，派发器取出来后交给 Dispatch 路由到各通道。
//
// 反序列化失败是永久错误（消息内容本身坏了，重试一万次也一样）。
type DispatchSender struct {
	// Routing 是严重度 → 通道映射（见 DefaultRouting）。
	Routing map[Severity][]Channel
	// Logger 可选。
	Logger *slog.Logger
}

// Send 实现 Sender。
func (s DispatchSender) Send(ctx context.Context, _ string, payload []byte, idempotencyKey string) error {
	var msg Message
	if err := json.Unmarshal(payload, &msg); err != nil {
		return fmt.Errorf("%w: bad message payload: %v", ErrPermanent, err)
	}
	if msg.IdempotencyKey == "" {
		msg.IdempotencyKey = idempotencyKey
	}
	return Dispatch(ctx, msg, s.Routing, s.Logger)
}
