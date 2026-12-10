// 本文件把查询 API（T6.4）接进索引器进程。
//
// # 为什么与索引器同进程
//
// 读接口和写索引共享同一份数据与同一个连接池，同进程意味着：
//
//   - 部署只有一个二进制、一份配置、一个健康检查；
//   - API 读到的永远是「这个索引器写出来的库」，不会出现两个进程
//     连到了不同的数据库而互相奇怪；
//   - 连接池天然共享，API 的读请求不会额外开一套连接。
//
// 代价是 API 的故障可能影响索引器。这里用两条约束控制它：
// API 监听失败【不】阻止索引器启动之后的扫描循环（只记错误日志），
// 且 http.Server 带读写超时，避免慢客户端占住连接。
//
// # 为什么用 ListenAndServe 的独立 goroutine
//
// 扫描循环是长驻的阻塞循环，HTTP 服务也是。两者互不依赖，
// 唯一的共享点是 store 的连接池（并发安全）与 ctx（停机信号）。
// 把 HTTP 放进同一个 select/errgroup 只会让停机逻辑更绕：
// ctx 取消后 Shutdown 优雅关闭，扫描循环自然返回。
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/kiven/chain/vault/internal/api"
	"github.com/kiven/chain/vault/internal/store"
)

// newAPIHandler 装配查询 API 的 handler。
//
// 可选的查询缓存（T9.2）由 cache 注入：传入 nil 或 TTL=0 时行为不变，
// 所以「开缓存」是一个纯粹的部署开关，不需要改代码路径。
func newAPIHandler(st *store.Store, cache *store.QueryCache, shard string, logger *slog.Logger) (http.Handler, error) {
	var transfers api.TransferQuerier = st
	if cache != nil {
		transfers = &cachedTransfers{store: st, cache: cache}
	}
	srv, err := api.New(api.Config{
		Transfers: transfers,
		Stats:     st,
		Shard:     shard,
		Logger:    logger,
	})
	if err != nil {
		return nil, err
	}
	return srv.Handler(), nil
}

// cachedTransfers 给 TransferQuerier 套一层查询缓存。
//
// 只缓存 /transfers 的读：/meta 读的是索引进度，它本来就每几秒就变，
// 缓存它只会让面板显示旧进度。
type cachedTransfers struct {
	store *store.Store
	cache *store.QueryCache
}

// QueryTransfers 实现 api.TransferQuerier。
func (c *cachedTransfers) QueryTransfers(ctx context.Context, f store.TransferFilter) ([]store.TransferRow, error) {
	return c.store.QueryTransfersCached(ctx, c.cache, f)
}

// serveAPI 在 addr 上启动查询 API，直到 ctx 取消。
//
// 返回 nil 表示因停机而退出；返回错误表示监听失败或服务异常退出。
func serveAPI(ctx context.Context, addr string, h http.Handler, logger *slog.Logger) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	logger.Info("api listening", "addr", ln.Addr().String())

	select {
	case <-ctx.Done():
		// 停机：给在途请求最多 5 秒写完。
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}
		return nil
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
