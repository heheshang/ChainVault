// Package httpserver 提供一个长驻进程里「启动 HTTP 服务 + 优雅停机」的唯一实现。
//
// 这个逻辑此前在三个 cmd 里被抄了三遍（indexer 的 serveAPI / serveMetrics、
// walletd 的 serve），三份的超时参数、停机窗口、错误处理都不完全一致。
// 抄写副本的真正代价不是重复的 20 行，而是【它们会各自演化】：
// 某天有人给 indexer 加了 ReadHeaderTimeout，walletd 那份没有，
// 于是同一个二进制家族里有一个可以被 Slowloris 拖死。
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// Options 是服务参数。零值有合理默认值。
type Options struct {
	// Name 用于日志（"api" / "metrics" / "walletd"）。
	Name string
	// ReadHeaderTimeout 默认 5s：挡住 Slowloris 式的半开连接。
	ReadHeaderTimeout time.Duration
	// ReadTimeout / WriteTimeout / IdleTimeout 默认 10s / 30s / 60s。
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
	// ShutdownTimeout 是优雅停机时等待在途请求的上限，默认 10s。
	ShutdownTimeout time.Duration
	// Logger 可选。
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.Name == "" {
		o.Name = "http"
	}
	if o.ReadHeaderTimeout <= 0 {
		o.ReadHeaderTimeout = 5 * time.Second
	}
	if o.ReadTimeout <= 0 {
		o.ReadTimeout = 10 * time.Second
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 30 * time.Second
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 60 * time.Second
	}
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = 10 * time.Second
	}
	return o
}

// Server 是一个受管理的 HTTP 服务。
type Server struct {
	opts Options
	srv  *http.Server
	ln   net.Listener
	log  *slog.Logger
}

// New 在 addr 上监听并准备好 handler，但不开始服务。
//
// 监听放在构造函数里是刻意的：端口被占用是【启动期】错误，
// 应该在装配阶段就暴露，而不是在 goroutine 里变成一个后台日志。
func New(addr string, h http.Handler, opts Options) (*Server, error) {
	opts = opts.withDefaults()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("httpserver: listen %s: %w", addr, err)
	}
	return &Server{
		opts: opts,
		ln:   ln,
		log:  opts.Logger,
		srv: &http.Server{
			Handler:           h,
			ReadHeaderTimeout: opts.ReadHeaderTimeout,
			ReadTimeout:       opts.ReadTimeout,
			WriteTimeout:      opts.WriteTimeout,
			IdleTimeout:       opts.IdleTimeout,
		},
	}, nil
}

// Addr 返回实际监听地址（端口为 0 时用于测试取随机端口）。
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve 阻塞服务直到 ctx 取消或服务异常退出。
//
// 返回 nil 表示因停机而正常退出；返回错误表示监听失败或服务异常。
func (s *Server) Serve(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() { errc <- s.srv.Serve(s.ln) }()
	s.logInfo("http listening", "name", s.opts.Name, "addr", s.Addr())

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.opts.ShutdownTimeout)
		defer cancel()
		if err := s.srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("httpserver: shutdown %s: %w", s.opts.Name, err)
		}
		return nil
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("httpserver: serve %s: %w", s.opts.Name, err)
	}
}

// Run 在后台启动服务；错误只记日志。
//
// 这是「附属服务」的标准姿势：查询 API 起不来不该拖死索引器——
// 写（索引）是主线，读与指标是附属。反过来让一个端口占用
// 把索引器拖死，等于把可用性绑在最不重要的环节上。
func (s *Server) Run(ctx context.Context) {
	go func() {
		if err := s.Serve(ctx); err != nil && ctx.Err() == nil {
			s.logError("http server stopped", "name", s.opts.Name, "addr", s.Addr(), "err", err.Error())
		}
	}()
}

// Close 立即关闭监听（不等待在途请求）。用于装配失败后的清理。
func (s *Server) Close() error { return s.ln.Close() }

func (s *Server) logInfo(msg string, args ...any) {
	if s.log != nil {
		s.log.Info(msg, args...)
	}
}

func (s *Server) logError(msg string, args ...any) {
	if s.log != nil {
		s.log.Error(msg, args...)
	}
}
