// 本文件是 T8.4 的验收测试：三通道分发、永久/临时错误分型、部分失败不阻塞。
package alert

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/smtp"
	"os"
	"strings"
	"sync"
	"testing"
)

// fakeChannel 是可编程的通道。
type fakeChannel struct {
	name  string
	err   error
	mu    sync.Mutex
	got   []Message
	calls int
}

func (f *fakeChannel) Name() string { return f.name }
func (f *fakeChannel) Deliver(_ context.Context, m Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.got = append(f.got, m)
	return f.err
}

func testMessage(sev Severity) Message {
	return Message{
		IdempotencyKey: "alert:0xabc:1",
		Severity:       sev,
		Title:          "large transfer",
		Body:           "1000 USDT",
		Fields:         map[string]string{"tx": "0xabc"},
		At:             base,
	}
}

// TestDispatchRoutesBySeverity 验证严重度决定通道集合。
func TestDispatchRoutesBySeverity(t *testing.T) {
	hook := &fakeChannel{name: "webhook"}
	mail := &fakeChannel{name: "email"}
	logCh := &fakeChannel{name: "log"}
	routing := map[Severity][]Channel{
		SeverityCritical: {hook, mail, logCh},
		SeverityWarning:  {hook, logCh},
		SeverityInfo:     {logCh},
	}

	for sev, want := range map[Severity]int{
		SeverityCritical: 3, SeverityWarning: 2, SeverityInfo: 1,
	} {
		hook.calls, mail.calls, logCh.calls = 0, 0, 0
		if err := Dispatch(context.Background(), testMessage(sev), routing, nil); err != nil {
			t.Fatalf("%s: %v", sev, err)
		}
		if got := hook.calls + mail.calls + logCh.calls; got != want {
			t.Fatalf("%s: %d deliveries, want %d", sev, got, want)
		}
	}
}

// TestDispatchPartialFailureDoesNotBlock 验证一个通道失败不影响其他通道。
func TestDispatchPartialFailureDoesNotBlock(t *testing.T) {
	hook := &fakeChannel{name: "webhook", err: errors.New("webhook down")}
	mail := &fakeChannel{name: "email"}
	logCh := &fakeChannel{name: "log"}
	routing := map[Severity][]Channel{SeverityCritical: {hook, mail, logCh}}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := Dispatch(context.Background(), testMessage(SeverityCritical), routing, logger); err != nil {
		t.Fatalf("partial failure must not error: %v", err)
	}
	if mail.calls != 1 || logCh.calls != 1 {
		t.Fatalf("email=%d log=%d, want 1 each", mail.calls, logCh.calls)
	}
}

// TestDispatchAllFailed 验证全失败才返回错误（outbox 据此重试）。
func TestDispatchAllFailed(t *testing.T) {
	hook := &fakeChannel{name: "webhook", err: errors.New("down")}
	mail := &fakeChannel{name: "email", err: errors.New("down")}
	routing := map[Severity][]Channel{SeverityCritical: {hook, mail}}
	if err := Dispatch(context.Background(), testMessage(SeverityCritical), routing, nil); err == nil {
		t.Fatal("all channels failed but Dispatch returned nil")
	}
}

// TestWebhookDeliver 验证载荷格式、幂等头与 2xx 成功。
func TestWebhookDeliver(t *testing.T) {
	var (
		mu      sync.Mutex
		gotBody Message
		gotKey  string
		gotCT   string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		gotKey = r.Header.Get("X-Idempotency-Key")
		gotCT = r.Header.Get("Content-Type")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ch := &WebhookChannel{URL: srv.URL}
	if err := ch.Deliver(context.Background(), testMessage(SeverityWarning)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotKey != "alert:0xabc:1" {
		t.Fatalf("idempotency header = %q", gotKey)
	}
	if gotCT != "application/json" {
		t.Fatalf("content type = %q", gotCT)
	}
	if gotBody.Title != "large transfer" || gotBody.Severity != SeverityWarning {
		t.Fatalf("body = %+v", gotBody)
	}
}

// TestWebhookErrorClassification 验证 4xx 永久、5xx/429 可重试。
func TestWebhookErrorClassification(t *testing.T) {
	cases := []struct {
		code      int
		permanent bool
	}{
		{http.StatusBadRequest, true},
		{http.StatusNotFound, true},
		{http.StatusTooManyRequests, false},
		{http.StatusInternalServerError, false},
		{http.StatusBadGateway, false},
	}
	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.code)
		}))
		err := (&WebhookChannel{URL: srv.URL}).Deliver(context.Background(), testMessage(SeverityInfo))
		srv.Close()
		if err == nil {
			t.Fatalf("%d: expected error", tc.code)
		}
		if got := errors.Is(err, ErrPermanent); got != tc.permanent {
			t.Fatalf("%d: permanent = %v, want %v (err=%v)", tc.code, got, tc.permanent, err)
		}
	}
}

// TestEmailDeliver 验证邮件头（Message-ID 幂等）与 SMTP 错误分型。
func TestEmailDeliver(t *testing.T) {
	var gotMsg []byte
	ch := &EmailChannel{
		Config: SMTPConfig{Host: "smtp.example.com", Port: 587, From: "bot@example.com", To: []string{"ops@example.com"}},
		SendMail: func(_ string, _ smtp.Auth, _ string, _ []string, msg []byte) error {
			gotMsg = msg
			return nil
		},
	}
	if err := ch.Deliver(context.Background(), testMessage(SeverityCritical)); err != nil {
		t.Fatal(err)
	}
	s := string(gotMsg)
	if !strings.Contains(s, "Message-ID: <alert:0xabc:1@chainvault>") {
		t.Fatalf("missing idempotent Message-ID:\n%s", s)
	}
	if !strings.Contains(s, "Subject: [ChainVault/critical]") {
		t.Fatalf("missing subject:\n%s", s)
	}

	// 5xx 是永久的，4xx 是可重试的。
	ch.SendMail = func(string, smtp.Auth, string, []string, []byte) error {
		return errors.New("550 5.1.1 user unknown")
	}
	if err := ch.Deliver(context.Background(), testMessage(SeverityCritical)); !errors.Is(err, ErrPermanent) {
		t.Fatalf("550 should be permanent, got %v", err)
	}
	ch.SendMail = func(string, smtp.Auth, string, []string, []byte) error {
		return errors.New("451 4.3.0 try again later")
	}
	if err := ch.Deliver(context.Background(), testMessage(SeverityCritical)); errors.Is(err, ErrPermanent) {
		t.Fatalf("451 should be retryable, got %v", err)
	}
}

// TestEmailIncompleteConfig 验证配置不全直接永久失败。
func TestEmailIncompleteConfig(t *testing.T) {
	ch := &EmailChannel{Config: SMTPConfig{}}
	if err := ch.Deliver(context.Background(), testMessage(SeverityInfo)); !errors.Is(err, ErrPermanent) {
		t.Fatalf("incomplete config should be permanent, got %v", err)
	}
}

// TestDefaultRouting 验证默认路由符合「critical 三通道、warning 两通道、info 一路」。
func TestDefaultRouting(t *testing.T) {
	r := DefaultRouting(&fakeChannel{name: "webhook"}, &fakeChannel{name: "email"}, &fakeChannel{name: "log"})
	if len(r[SeverityCritical]) != 3 || len(r[SeverityWarning]) != 2 || len(r[SeverityInfo]) != 1 {
		t.Fatalf("routing sizes = %d/%d/%d", len(r[SeverityCritical]), len(r[SeverityWarning]), len(r[SeverityInfo]))
	}
}

// TestDispatchAsOutboxSender 验证 Dispatch 可以作为 T8.3 的 Sender 使用：
// 一条 outbox 消息投递到多个通道，幂等键贯穿始终。
func TestDispatchAsOutboxSender(t *testing.T) {
	hook := &fakeChannel{name: "webhook"}
	logCh := &fakeChannel{name: "log"}
	routing := map[Severity][]Channel{SeverityCritical: {hook, logCh}}
	msg := testMessage(SeverityCritical)

	if err := Dispatch(context.Background(), msg, routing, nil); err != nil {
		t.Fatal(err)
	}
	for _, ch := range []*fakeChannel{hook, logCh} {
		if len(ch.got) != 1 || ch.got[0].IdempotencyKey != msg.IdempotencyKey {
			t.Fatalf("%s got %+v", ch.name, ch.got)
		}
	}
}

// TestFileChannel 验证文件通道：并发写入不丢行、每行是合法 JSON 且带幂等键。
func TestFileChannel(t *testing.T) {
	path := t.TempDir() + "/alerts.jsonl"
	ch := &FileChannel{Path: path}

	const n = 50
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msg := testMessage(SeverityWarning)
			msg.IdempotencyKey = fmt.Sprintf("alert:%d", i)
			if err := ch.Deliver(context.Background(), msg); err != nil {
				t.Errorf("deliver: %v", err)
			}
		}(i)
	}
	wg.Wait()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != n {
		t.Fatalf("%d lines, want %d", len(lines), n)
	}
	seen := map[string]bool{}
	for _, ln := range lines {
		var got struct {
			IdempotencyKey string `json:"idempotency_key"`
			Channel        string `json:"channel"`
		}
		if err := json.Unmarshal([]byte(ln), &got); err != nil {
			t.Fatalf("invalid json line %q: %v", ln, err)
		}
		if got.Channel != "file" || got.IdempotencyKey == "" {
			t.Fatalf("bad line: %+v", got)
		}
		seen[got.IdempotencyKey] = true
	}
	if len(seen) != n {
		t.Fatalf("%d unique keys, want %d", len(seen), n)
	}
}
