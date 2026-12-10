// 本文件是 T9.2 的缓存收益基准：同一批重复查询，走缓存 vs 不走。
//
// 跑法:
//
//	go test -run '^$' -bench BenchmarkQueryCache -benchmem ./internal/store/
//
// 两个子基准的唯一差别是「有没有缓存」，loader 完全相同（返回固定行）,
// 所以差值就是缓存的净收益。
package store

import (
	"context"
	"testing"
	"time"
)

// BenchmarkQueryCache 对比无缓存与有缓存的重复查询。
func BenchmarkQueryCache(b *testing.B) {
	ctx := context.Background()
	rows := sampleRows(50)
	// slowLoader 模拟一次真实的数据库往返（约 1ms）：
	// 没有这个代价，缓存的开销反而比"什么都不做"更贵，对比没有意义。
	slowLoader := func(context.Context) ([]TransferRow, error) {
		time.Sleep(time.Millisecond)
		return rows, nil
	}

	b.Run("no-cache-db-1ms", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := slowLoader(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("memory-cache-db-1ms", func(b *testing.B) {
		c := NewQueryCache(CacheConfig{TTL: time.Minute})
		if _, err := c.Get(ctx, "hot", slowLoader); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := c.Get(ctx, "hot", slowLoader); err != nil {
				b.Fatal(err)
			}
		}
	})
}
