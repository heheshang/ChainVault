// Package registry 提供一个并发安全的「地址 → 订阅者」事件注册表。
//
// 设计要点（对应蓝图 T2.2 / 教程 5.2、专题演练 5）：
//
//  1. map 由 sync.RWMutex 保护：Subscribe / Unsubscribe 走写锁，
//     Broadcast 走读锁。读锁允许多个 Broadcast 并行，但会阻塞写锁。
//  2. 每个订阅者拿到一个带缓冲的 channel（SubscriberBuffer = 16），
//     缓冲的作用是吸收突发流量，让 Broadcast 几乎不阻塞。
//  3. Broadcast 用 select + default 做非阻塞投递：缓冲区满时直接丢弃
//     事件并计数，绝不阻塞生产者。
//  4. **绝不 close 订阅者的 channel**。close 与并发 send 撞在一起就是
//     "send on closed channel" panic 的经典来源；而且 close 的语义是
//     「不会再有新事件」，而退订语义是「不再给我发」，两者不同。
//     消费方应通过自己的 done/ctx 通道来终止读取循环。
//
// 零值可用：Registry 的零值可以直接使用（map 会在首次写入前惰性初始化），
// 但工程上更推荐用 New()，避免每个使用点都要判断 nil。
//
// 规模瓶颈（教程 5.2 自问：百万订阅量时这套设计的瓶颈在哪一层？换什么结构？）
//
// 瓶颈分层：
//
//  1. 锁层：Broadcast 全程持 RLock，一个地址只有一个订阅者集合时成本尚可，
//     但百万地址时每次广播都要 RLock + map 查找 + 遍历，读锁虽然可并行，
//     却在有写者（Subscribe/Unsubscribe）时会被 writer 挡住，形成停顿。
//
//  2. 分发层：每个订阅者一个 channel + 一个 goroutine，百万订阅者 = 百万 goroutine
//     与百万个 16 槽缓冲（约 16*sizeof(Event) 每条），内存与调度开销先炸。
//
//  3. 投递层：一次广播要向 N 个 channel 各发一次，是 O(订阅者数) 的扇出；
//     慢消费者靠丢弃兜底，等于「静默丢数据」，百万量级下无法接受丢失。
//
//     换结构的方向：
//
//  1. 分片（sharding）：把 addr 哈希到 N 个 shard，每个 shard 一把锁，
//     把锁竞争降为 1/N；或用 sync.Map 做无锁读路径。
//
//  2. 共享缓冲 + 批量扇出：每地址一个共享 ring buffer，而不是每订阅者一个 channel，
//     配合每订阅者一个「游标 + 条件变量/信号量」的批量投递，channel 数从 O(订阅者)
//     降到 O(地址)，内存降一个量级。
//
//  3. 零拷贝多播：Redis Pub/Sub、NATS、etcd watch 走共享日志，
//     订阅者各自带 offset 读同一份不可变日志，用发布序号 + 追赶机制解决慢消费者
//     （而不是丢事件），扇出从「写 N 次」变成「写 1 次 + N 次读」。
//
//  4. 分层：先按地址前缀/链分区做粗过滤，再在分区内广播，减少每层的扇出基数。
package registry

import (
	"strings"
	"sync"
	"sync/atomic"
)

// SubscriberBuffer 是每个订阅者 channel 的缓冲容量。
const SubscriberBuffer = 16

// Event 是注册表分发的最小单元。
//
// 同一个地址可以注册多个订阅者（例如风控引擎和告警分发器都关心同一个地址），
// 它们会各自收到一份独立的 Event 副本。
type Event struct {
	// Addr 是事件所属地址，也是路由键：Broadcast 只投递给订阅了该地址的订阅者。
	Addr string
	// BlockNumber 是事件来源区块号，0 表示未知。
	BlockNumber uint64
	// Data 是事件负载，调用方自行定义语义。
	Data []byte
}

// Registry 是并发安全的订阅注册表。
//
// 内部结构：addr -> 该地址下所有订阅者的 channel 集合。
// 用「地址 -> 订阅者集合」而不是「地址 -> 单个 channel」，是因为同一个地址
// 通常有多个独立消费方，而 Unsubscribe(addr) 的语义是「这个地址我不关心了」。
type Registry struct {
	mu sync.RWMutex
	// subs 必须是 map[string]map[uint64]chan Event；
	// nil map 不能写（panic: assignment to entry in nil map），所以惰性初始化。
	subs map[string]map[uint64]chan Event
	// nextID 给每个订阅者分配唯一 ID，避免同地址多订阅时相互覆盖。
	nextID atomic.Uint64
	// dropped 统计因慢消费者导致被丢弃的事件总数。
	dropped atomic.Uint64
	// delivered 统计成功投递的事件总数。
	delivered atomic.Uint64
}

// New 创建一个空的注册表。
func New() *Registry {
	return &Registry{subs: make(map[string]map[uint64]chan Event)}
}

// Subscribe 订阅某个地址，返回该订阅者专属的事件 channel。
//
// 同一个地址可以重复 Subscribe，每次得到一个独立 channel（内部按订阅者 ID 区分）。
// 调用方负责最终释放引用；本包不会关闭返回的 channel。
func (r *Registry) Subscribe(addr string) <-chan Event {
	key := normalize(addr)

	ch := make(chan Event, SubscriberBuffer)
	id := r.nextID.Add(1)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.subs == nil {
		// 零值 Registry 的惰性初始化：nil map 不可写。
		r.subs = make(map[string]map[uint64]chan Event)
	}
	set, ok := r.subs[key]
	if !ok {
		set = make(map[uint64]chan Event)
		r.subs[key] = set
	}
	set[id] = ch
	return ch
}

// Unsubscribe 退订某个地址：移除该地址下的全部订阅者。
//
// 退订后该地址不再收到任何新事件；已经投递到 channel 里的事件仍可被读完。
// 返回值表示退订前该地址是否存在订阅者。
//
// 注意：本方法不会 close 任何 channel。
func (r *Registry) Unsubscribe(addr string) bool {
	key := normalize(addr)

	// 写锁会等待所有正在进行的 Broadcast（读锁）结束，
	// 因此 Unsubscribe 返回后，保证不会再有事件投递给该地址的订阅者。
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.subs == nil {
		return false
	}
	set, ok := r.subs[key]
	if !ok {
		return false
	}
	delete(r.subs, key)
	return len(set) > 0
}

// Broadcast 把事件投递给所有订阅了该地址的订阅者。
//
// 投递是「尽力而为」：某个订阅者的缓冲区满时，事件对它被丢弃（并计数），
// 但不会阻塞 Broadcast，也不会影响其他订阅者。
func (r *Registry) Broadcast(ev Event) {
	key := normalize(ev.Addr)

	// 持读锁完成整轮投递：既避免对 map 的并发写，
	// 又保证「Unsubscribe 返回后不再投递」的可见性保证。
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.subs == nil {
		return
	}
	set, ok := r.subs[key]
	if !ok {
		return
	}
	for _, ch := range set {
		select {
		case ch <- ev:
			r.delivered.Add(1)
		default:
			// 慢消费者：缓冲区满，丢弃本事件，绝不阻塞。
			r.dropped.Add(1)
		}
	}
}

// Subscribers 返回当前所有地址下的订阅者总数。
func (r *Registry) Subscribers() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	total := 0
	for _, set := range r.subs {
		total += len(set)
	}
	return total
}

// SubscriberCount 返回指定地址当前的订阅者数量。
func (r *Registry) SubscriberCount(addr string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.subs[normalize(addr)])
}

// Dropped 返回因慢消费者被丢弃的事件总数。
func (r *Registry) Dropped() uint64 { return r.dropped.Load() }

// Delivered 返回成功投递的事件总数。
func (r *Registry) Delivered() uint64 { return r.delivered.Load() }

// normalize 统一地址键，避免 "0xAbC" 与 "0xabc" 被当成两个地址。
func normalize(addr string) string {
	return strings.ToLower(strings.TrimSpace(addr))
}
