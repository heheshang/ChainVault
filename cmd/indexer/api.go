// 本文件把查询 API 接进索引器进程。
//
// # 为什么与索引器同进程
//
// 读接口和写索引共享同一份数据与同一个连接池，同进程意味着：
//
//   - 部署只有一个二进制、一份配置、一个健康检查；
//   - API 读到的永远是「这个索引器写出来的库」；
//   - 连接池天然共享，读请求不会额外开一套连接。
//
// 代价是 API 的故障可能影响索引器。这个代价由 httpserver.Run 承担：
// 服务起不来只记日志、不退出（写是主线，读是附属）。
package main

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/kiven/chain/vault/internal/api"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/store"
	"github.com/redis/go-redis/v9"
)

// newAPIHandler 装配查询 API 的 handler。
//
// 可选的查询缓存由 cache 注入：传入 nil 或 TTL=0 时行为不变，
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

// queryCache 按配置构造两级查询缓存；未启用时返回 nil。
//
// Redis 层是可选的：配了 REDIS_URL 才有跨进程共享。连不上只记日志、
// 退回纯内存层 —— 缓存是加速手段，不能因为 Redis 抖动把查询拖死。
func queryCache(ctx context.Context, cfg *config.Indexer, logger *slog.Logger) *store.QueryCache {
	if cfg.QueryCacheTTL <= 0 {
		return nil
	}
	cacheCfg := store.CacheConfig{TTL: cfg.QueryCacheTTL}
	if cfg.RedisURL != "" {
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			logger.Error("query cache: bad REDIS_URL, using memory only", "err", err.Error())
		} else {
			rc := redis.NewClient(opts)
			if err := rc.Ping(ctx).Err(); err != nil {
				logger.Error("query cache: redis unreachable, using memory only", "err", err.Error())
				_ = rc.Close()
			} else {
				cacheCfg.Redis = rc
				logger.Info("query cache redis enabled", "addr", opts.Addr)
			}
		}
	}
	logger.Info("query cache enabled", "ttl", cfg.QueryCacheTTL)
	return store.NewQueryCache(cacheCfg)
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
