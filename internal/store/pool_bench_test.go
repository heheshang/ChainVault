// 本文件是 T9.2 的「连接池参数调优」证据。
//
// # 为什么池大小必须与并发度匹配
//
// 索引器的写事务是串行的（游标单调推进，见 scanner.go 的设计说明），
// 所以写入侧 4 条连接足够。但查询 API 与索引器共享同一个池：
//
//	池太小 → API 的读请求排队等索引器写完，P99 被写事务的长尾拖高
//	池太大 → 每条连接在 PG 侧都是一个进程，内存与上下文切换线性增长，
//	        而且超过 PG 的 max_connections 后新连接直接被拒
//
// 「够用且不超过需要」才是调优，而不是「越大越快」。
//
// # 怎么测
//
// 用 BenchmarkPoolSizing 对同一个 store 跑不同池大小的查询负载，
// 数据全部来自本地 PG（可用时），否则 skip。它量的是「读吞吐」，
// 不是「写入」：写入并行度由游标约束，调大池也不会更快。
package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// poolSizes 是被对比的池大小（与 defaultMaxConns 一起构成对照）。
var poolSizes = []int32{2, 4, 8, 16}

// BenchmarkPoolSizing 对比不同连接池大小下的并发查询吞吐。
//
// 需要一个已有数据的库（DATABASE_URL）。没有数据时它仍然能跑 ——
// 查询返回空页，量的是「连接与往返成本」，这正是池大小影响的部分。
func BenchmarkPoolSizing(b *testing.B) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		b.Skip("DATABASE_URL 未设置，跳过连接池基准")
	}
	ctx := context.Background()

	for _, size := range poolSizes {
		b.Run(fmt.Sprintf("maxconns-%d", size), func(b *testing.B) {
			st, err := NewWithPool(ctx, dsn, size)
			if err != nil {
				b.Fatalf("open pool: %v", err)
			}
			defer st.Close()

			b.ReportAllocs()
			b.ResetTimer()
			// 并发度固定为池大小：这是「池刚好够用」的配置。
			// 若并发 > 池，多出来的 goroutine 只是在排队，测不出额外吞吐。
			b.SetParallelism(int(size))
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := st.QueryTransfers(ctx, TransferFilter{Limit: 50})
					if err != nil {
						b.Fatalf("query: %v", err)
					}
				}
			})
			b.StopTimer()
			_ = time.Now()
		})
	}
}
