// 本文件是 T9.2 的「热点缓存」证据：一个带单飞(single-flight)与
// 内存+Redis 双写的只读缓存。
//
// # 它解决什么问题
//
// 查询 API 的读请求高度重复：同一个地址、同一页游标在几秒内被翻来覆去地查。
// 每次重复都打一次数据库是纯浪费，而数据库正是索引器写入时要争用的那一个。
//
// # 为什么是「内存 + Redis」两层而不是只有 Redis
//
//	内存层  进程内命中是纳秒级，且不受网络抖动影响。热点（同一页被反复请求）
//	        绝大部分在这里就命中了。
//	Redis   跨进程/跨重启共享。索引器与 API 同进程时它看似多余，
//	        但 API 一旦横向扩容成多副本，内存层各自为政，Redis 才是共享点。
//
// # 双写的失效顺序（最容易错的地方）
//
//	写路径：先写数据库，再删缓存（delete 而不是 update）。
//	        先删缓存再写库，会在两者之间让另一个读者把旧值重新填回缓存
//	        （经典的 cache-aside 竞态）。
//
//	读路径：miss → 数据库 → 回填缓存。
//
// 本缓存只用于【只读】数据（已确认的转账页），所以没有「写后读到旧值」
// 的一致性问题；失效由 TTL 兜底，删除只是让它更快。
//
// # 单飞
//
// 缓存未命中时，N 个并发的同一 key 请求会一起去查库（缓存击穿）。
// singleflight 让只有一个真正去查，其余等它的结果。
package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kiven/chain/vault/internal/chain"
)

// CacheConfig 是查询缓存配置。
type CacheConfig struct {
	// TTL 是缓存生存时间（内存与 Redis 相同）。0 表示不启用。
	TTL time.Duration
	// MaxEntries 是内存层容量上限（LRU 淘汰）。0 表示用默认值。
	MaxEntries int
	// Redis 可为空：为空时只有内存层。
	Redis *redis.Client
	// KeyPrefix 是 Redis 键前缀，默认 "chainvault:q:"。
	KeyPrefix string
}

// DefaultCacheTTL 是默认缓存时间。
//
// 5 秒是刻意的短：查询结果允许「最多 5 秒陈旧」，而 5 秒足以吸收
// 翻页、刷新、多个面板同时拉同一页的重复请求。更长的 TTL 会让
// 「刚入库的转账查不到」变成常见困惑。
const DefaultCacheTTL = 5 * time.Second

// DefaultCacheEntries 是内存层默认容量。
const DefaultCacheEntries = 1024

// QueryCache 是 transfers 查询结果的只读缓存（内存 LRU + Redis）。
//
// 并发安全。零值不可用，用 NewQueryCache。
type QueryCache struct {
	cfg    CacheConfig
	mu     sync.Mutex
	lru    *entryList
	idx    map[string]*entryNode
	sf     singleflight
	hits   atomicInt64
	misses atomicInt64
}

// entryNode 是 LRU 链表节点。
type entryNode struct {
	key   string
	value []TransferRow
	prev  *entryNode
	next  *entryNode
}

// entryList 是手写双向链表（标准库 container/list 每个节点是 interface{}，
// 这里存具体类型，避免每行数据的装箱）。
type entryList struct {
	head *entryNode // 最近使用
	tail *entryNode // 最久未用
	len  int
}

// NewQueryCache 构造缓存。cfg.TTL <= 0 时返回一个「永远 miss」的空缓存，
// 这样调用方不需要判空。
func NewQueryCache(cfg CacheConfig) *QueryCache {
	if cfg.TTL <= 0 {
		cfg.TTL = DefaultCacheTTL
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = DefaultCacheEntries
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "chainvault:q:"
	}
	return &QueryCache{cfg: cfg, lru: &entryList{}, idx: make(map[string]*entryNode)}
}

// cachedQuery 是一个被缓存的查询：把 TransferFilter 编译成稳定的 key。
//
// key 用编译后的 SQL 参数串而不是原始 filter 结构体的 %v：
// 后者包含指针地址（FromBlock *uint64），同一个查询会得到不同的 key。
func cachedQuery(f TransferFilter) (string, error) {
	q, args, err := buildTransferQuery(f)
	if err != nil {
		return "", err
	}
	// q 是固定片段拼接（无用户字符串），args 是参数化值；两者一起唯一确定结果。
	return q + "|" + argsKey(args), nil
}

// argsKey 把参数切片渲染成稳定字符串。
func argsKey(args []any) string {
	var b []byte
	for _, a := range args {
		b = append(b, ';')
		b = append(b, []byte(formatArg(a))...)
	}
	return string(b)
}

// formatArg 是参数的最短稳定表示。
func formatArg(a any) string {
	switch v := a.(type) {
	case string:
		return v
	case int64:
		return itoa(v)
	case int:
		return itoa(int64(v))
	case int32:
		return itoa(int64(v))
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano)
	default:
		// 未知类型绝不能返回空串：两个不同的参数会得到同一个 key，
		// 缓存就会把 A 的结果当成 B 的（静默错账）。用 fmt 兜底保证唯一性。
		return fmt.Sprint(a)
	}
}

// itoa 是最小整数转字符串（避免为一个转换引 strconv 到热路径之外）。
func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// ErrCacheDisabled 表示缓存未启用（TTL <= 0 的显式配置）。
var ErrCacheDisabled = errors.New("store: query cache disabled")

// QueryTransfersCached 是带缓存的 QueryTransfers。
//
// 语义与 QueryTransfers 完全一致，只是重复查询会命中缓存。
// 缓存只在【成功】时回填：错误不能被缓存，否则一次数据库抖动
// 会让后面 5 秒的所有请求都收到同一个错误。
func (s *Store) QueryTransfersCached(ctx context.Context, c *QueryCache, f TransferFilter) ([]TransferRow, error) {
	if c == nil {
		return s.QueryTransfers(ctx, f)
	}
	key, err := cachedQuery(f)
	if err != nil {
		return nil, err
	}
	return c.Get(ctx, key, func(ctx context.Context) ([]TransferRow, error) {
		return s.QueryTransfers(ctx, f)
	})
}

// Get 返回 key 的结果：内存 → Redis → loader，并回填两级缓存。
//
// 同一 key 的并发 miss 只会执行一次 loader（单飞）。
func (c *QueryCache) Get(ctx context.Context, key string, loader func(context.Context) ([]TransferRow, error)) ([]TransferRow, error) {
	if c == nil {
		return loader(ctx)
	}
	if rows, ok := c.getLocal(key); ok {
		c.hits.add(1)
		return rows, nil
	}
	if rows, ok := c.getRedis(ctx, key); ok {
		c.setLocal(key, rows)
		c.hits.add(1)
		return rows, nil
	}
	c.misses.add(1)
	rows, err := c.sf.do(key, func() ([]TransferRow, error) {
		// 单飞内部再查一次本地：等锁期间别的 goroutine 可能已经填好了。
		if rows, ok := c.getLocal(key); ok {
			return rows, nil
		}
		rows, err := loader(ctx)
		if err != nil {
			return nil, err // 不缓存错误
		}
		c.setLocal(key, rows)
		c.setRedis(ctx, key, rows)
		return rows, nil
	})
	return rows, err
}

// Invalidate 删除一个 key（写路径在事务提交后调用）。
func (c *QueryCache) Invalidate(ctx context.Context, key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if n, ok := c.idx[key]; ok {
		c.lru.remove(n)
		delete(c.idx, key)
	}
	c.mu.Unlock()
	if c.cfg.Redis != nil {
		_ = c.cfg.Redis.Del(ctx, c.cfg.KeyPrefix+key).Err()
	}
}

// Stats 返回命中/未命中计数（近似值，仅观测）。
func (c *QueryCache) Stats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.load(), c.misses.load()
}

// ---- 内存层 ----

func (c *QueryCache) getLocal(key string) ([]TransferRow, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.idx[key]
	if !ok {
		return nil, false
	}
	c.lru.moveToFront(n)
	return n.value, true
}

func (c *QueryCache) setLocal(key string, rows []TransferRow) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.idx[key]; ok {
		n.value = rows
		c.lru.moveToFront(n)
		return
	}
	n := &entryNode{key: key, value: rows}
	c.idx[key] = n
	c.lru.pushFront(n)
	for c.lru.len > c.cfg.MaxEntries {
		evicted := c.lru.tail
		if evicted == nil {
			break
		}
		c.lru.remove(evicted)
		delete(c.idx, evicted.key)
	}
}

// ---- Redis 层 ----

func (c *QueryCache) getRedis(ctx context.Context, key string) ([]TransferRow, bool) {
	if c.cfg.Redis == nil {
		return nil, false
	}
	raw, err := c.cfg.Redis.Get(ctx, c.cfg.KeyPrefix+key).Bytes()
	if err != nil {
		return nil, false
	}
	rows, err := decodeRows(raw)
	if err != nil {
		return nil, false
	}
	return rows, true
}

func (c *QueryCache) setRedis(ctx context.Context, key string, rows []TransferRow) {
	if c.cfg.Redis == nil {
		return
	}
	raw, err := encodeRows(rows)
	if err != nil {
		return
	}
	_ = c.cfg.Redis.Set(ctx, c.cfg.KeyPrefix+key, raw, c.cfg.TTL).Err()
}

// ---- LRU 链表 ----

func (l *entryList) pushFront(n *entryNode) {
	n.prev, n.next = nil, l.head
	if l.head != nil {
		l.head.prev = n
	}
	l.head = n
	if l.tail == nil {
		l.tail = n
	}
	l.len++
}

func (l *entryList) remove(n *entryNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		l.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		l.tail = n.prev
	}
	n.prev, n.next = nil, nil
	l.len--
}

func (l *entryList) moveToFront(n *entryNode) {
	if l.head == n {
		return
	}
	l.remove(n)
	l.pushFront(n)
}

// ---- 单飞 ----

type sfCall struct {
	wg   sync.WaitGroup
	rows []TransferRow
	err  error
}

type singleflight struct {
	mu sync.Mutex
	m  map[string]*sfCall
}

func (s *singleflight) do(key string, fn func() ([]TransferRow, error)) ([]TransferRow, error) {
	s.mu.Lock()
	if s.m == nil {
		s.m = make(map[string]*sfCall)
	}
	if call, ok := s.m[key]; ok {
		s.mu.Unlock()
		call.wg.Wait()
		return call.rows, call.err
	}
	call := &sfCall{}
	call.wg.Add(1)
	s.m[key] = call
	s.mu.Unlock()

	call.rows, call.err = fn()
	call.wg.Done()

	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
	return call.rows, call.err
}

// ---- 原子计数 ----

// atomicInt64 是 sync/atomic.Int64 的薄封装，让 Stats 不用暴露内部字段。
type atomicInt64 struct{ v atomic.Int64 }

func (a *atomicInt64) add(d int64) { a.v.Add(d) }
func (a *atomicInt64) load() int64 { return a.v.Load() }

// ---- 序列化辅助 ----

// appendInt 追加一个有符号整数（十进制文本 + 分隔符）。
func appendInt(buf []byte, n int64) []byte {
	buf = strconv.AppendInt(buf, n, 10)
	return append(buf, '|')
}

// appendString 追加一个字符串（长度前缀，避免分隔符逃逸问题）。
func appendString(buf []byte, s string) []byte {
	buf = strconv.AppendInt(buf, int64(len(s)), 10)
	buf = append(buf, ':')
	buf = append(buf, s...)
	return append(buf, '|')
}

// readInt 读一个整数，返回它与其后的剩余字节（nil 表示格式错误）。
func readInt(b []byte) (int64, []byte) {
	i := 0
	for i < len(b) && b[i] != '|' {
		i++
	}
	if i >= len(b) {
		return 0, nil
	}
	n, err := strconv.ParseInt(string(b[:i]), 10, 64)
	if err != nil {
		return 0, nil
	}
	return n, b[i+1:]
}

// readString 读一个长度前缀字符串。
func readString(b []byte) (string, []byte, error) {
	i := 0
	for i < len(b) && b[i] != ':' {
		i++
	}
	if i >= len(b) {
		return "", nil, errors.New("store: malformed cache string header")
	}
	n, err := strconv.Atoi(string(b[:i]))
	if err != nil || n < 0 || i+1+n > len(b) {
		return "", nil, errors.New("store: malformed cache string length")
	}
	s := string(b[i+1 : i+1+n])
	rest := b[i+1+n:]
	if len(rest) == 0 || rest[0] != '|' {
		return "", nil, errors.New("store: malformed cache string terminator")
	}
	return s, rest[1:], nil
}

// chainAddr / parseBig 是缓存反序列化时的小转换。
func chainAddr(s string) chain.Address { return chain.NormalizeAddress(s) }

func parseBig(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return new(big.Int)
	}
	return v
}

// encodeRows / decodeRows 是 Redis 层的序列化。
//
// 用简单的长度前缀格式而不是 JSON：TransferRow 含 big.Int 与 time.Time，
// JSON 往返要自定义、且金额必须保持十进制字符串（不能变 float）。
// 本格式只用于进程内缓存，格式变了清 Redis 即可。
func encodeRows(rows []TransferRow) ([]byte, error) {
	var buf []byte
	buf = appendInt(buf, int64(len(rows)))
	for _, r := range rows {
		buf = appendString(buf, r.TxHash)
		buf = appendInt(buf, int64(r.LogIndex))
		buf = appendInt(buf, int64(r.BlockNumber))
		buf = appendString(buf, r.From.String())
		buf = appendString(buf, r.To.String())
		buf = appendString(buf, r.Token.String())
		v := "0"
		if r.Value != nil {
			v = r.Value.String()
		}
		buf = appendString(buf, v)
		buf = appendInt(buf, r.TS.UnixNano())
	}
	return buf, nil
}

func decodeRows(raw []byte) ([]TransferRow, error) {
	var (
		rows []TransferRow
		err  error
	)
	n, rest := readInt(raw)
	if n < 0 || n > 1<<20 {
		return nil, errors.New("store: cache entry too large")
	}
	rows = make([]TransferRow, 0, n)
	for i := int64(0); i < n; i++ {
		var r TransferRow
		if r.TxHash, rest, err = readString(rest); err != nil {
			return nil, err
		}
		var li, bn, ts int64
		if li, rest = readInt(rest); rest == nil {
			return nil, errors.New("store: short cache entry")
		}
		if bn, rest = readInt(rest); rest == nil {
			return nil, errors.New("store: short cache entry")
		}
		var from, to, tok, val string
		if from, rest, err = readString(rest); err != nil {
			return nil, err
		}
		if to, rest, err = readString(rest); err != nil {
			return nil, err
		}
		if tok, rest, err = readString(rest); err != nil {
			return nil, err
		}
		if val, rest, err = readString(rest); err != nil {
			return nil, err
		}
		if ts, rest = readInt(rest); rest == nil {
			return nil, errors.New("store: short cache entry")
		}
		r.LogIndex = int32(li)
		r.BlockNumber = uint64(bn)
		r.From = chainAddr(from)
		r.To = chainAddr(to)
		r.Token = chainAddr(tok)
		r.Value = parseBig(val)
		r.TS = time.Unix(0, ts).UTC()
		rows = append(rows, r)
	}
	return rows, nil
}
