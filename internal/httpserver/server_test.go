package httpserver

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestServeShutsDownOnContextCancel 是优雅停机的验收：
// ctx 取消后 Serve 必须在停机窗口内返回 nil，而不是一直阻塞。
func TestServeShutsDownOnContextCancel(t *testing.T) {
	srv, err := New("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}), Options{Name: "test", ShutdownTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()

	// 等到真的能服务（避免在 Listen 之前就取消）。
	resp, err := http.Get("http://" + srv.Addr() + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "ok" {
		t.Fatalf("body = %q", body)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil on graceful shutdown", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after ctx cancel")
	}
}

// TestNewRejectsOccupiedPort：端口占用必须是启动期错误，不能变成后台日志。
func TestNewRejectsOccupiedPort(t *testing.T) {
	first, err := New("127.0.0.1:0", http.NotFoundHandler(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Close() }()

	if _, err := New(first.Addr(), http.NotFoundHandler(), Options{}); err == nil {
		t.Fatal("want error when address is already in use")
	} else if !strings.Contains(err.Error(), "listen") {
		t.Fatalf("error must mention listen: %v", err)
	}
}
