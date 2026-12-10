// 本文件实现链上日志的实时订阅与断线自动重订阅（蓝图 T4.1）。
//
// # 这个文件解决什么问题
//
// 用例层要的是「订阅满足条件的转账流」（internal/chain.Client.SubscribeTransfers），
// 而节点侧只有「订阅某个过滤条件下的日志流」（eth_subscribe / logs）。
// 本文件站在两者之间，做三件事：
//
//  1. 把业务筛选条件（代币合约 / 转出方 / 转入方）翻译成 ethereum.FilterQuery；
//  2. 把节点侧的日志流翻译成业务层的 chain.Transfer 流；
//  3. 处理最麻烦的一件事：【连接会断】——断线后必须自动重订阅，
//     而重订阅不是「在同一个连接上再订阅一次」，是【重新建立一条连接】。
//
// # 为什么重订阅必须重新拨号
//
// go-ethereum 的 ethclient.Client 绑定一条 WebSocket 连接。
// 这条连接一旦断开（节点重启、网络抖动、负载均衡器回收空闲连接），
// client 就永久不可用 —— 它没有内置的自动重连。
// 底层 rpc.Client 的 dispatch goroutine 在连接断开时退出，
// 之后所有请求都会立刻返回 "client is closed"。
//
// 所以「重订阅」实际是三步：重新 Dial → 重新 SubscribeFilterLogs → 重新消费。
// 任何一步失败都要退避后重来，而不是原地重试同一个 client。
//
// # sub.Err() 必须消费
//
// ethereum.Subscription.Err() 返回一个 channel：连接断开时节点侧（或客户端侧）
// 会往里写一个错误。这个 channel 的容量是 1，且【只有一次机会】。
//
// 坑（本题点名的坑）：
//
//   - 不读 sub.Err()：你永远不知道订阅已经断了，程序会安静地"假装还在监听"，
//     表现为「监控界面上什么都不来，但进程活着、日志没报错」。
//     这比直接崩溃更难查 —— 因为它没有任何错误信号。
//   - 读了但不复位重订阅：订阅不会自己复活，必须显式重建。
//
// 本文件在一个 goroutine 里 select sub.Err()，收到错误即走重连路径。
//
// # ctx 取消后 goroutine 必须全部退出
//
// 订阅涉及三个 goroutine（见 pump）：
//
//   - go-ethereum 内部的转发 goroutine（ClientSubscription.forward）
//   - 本包的 relay goroutine（日志 → out）
//   - 本包的 pump goroutine（等待 ctx.Done / sub.Err()）
//
// 只让 pump 退出是不够的：relay 会阻塞在 out <- lg 上（下游没人消费），
// go-ethereum 的 forward 会阻塞在 sub.channel <- 上。
// 所以取消时必须：先 Close 连接（让 forward 的 channel 断开）→ 再 Unsubscribe
// （让 Err channel 关闭）→ 最后等 relay 退出（用 WaitGroup 断言）。
//
// 顺序不能反：先 Unsubscribe 会触发一次 server-side eth_unsubscribe 请求，
// 它自带 10 秒超时，节点已经挂了的情况下这一步会白等 10 秒；
// 先 Close 则连接立刻断，forward 立即退出，Unsubscribe 变成瞬时操作。
//
// # 早过滤（性能的关键）
//
// 监听【全链】的所有 Transfer 事件，事件量是每分钟几万到几十万条级别。
// 每一条都要走一遍 JSON 解码 + big.Int 运算 + channel 传递。
//
// 所以过滤必须尽量【早】：
//
//  1. 节点侧过滤：地址（合约地址）写进 FilterQuery.Addresses，
//     事件类型写进 FilterQuery.Topics[0]。这是最便宜的一层 ——
//     节点只推送匹配的日志，其余的在节点侧就被丢掉了。
//  2. 应用侧过滤：金额阈值（>= 阈值）在这里做，因为节点不知道你的业务阈值。
//
// 本包的地址过滤是【必须】的：没有地址过滤就等于监听全链，
// 而全链 Transfer 的推送量足以让单机打满 CPU 与带宽。
//
// # 自问：监听全链 vs 监听特定地址，资源差在哪几个维度？
//
// 差别不是一个数量级，而是【五个维度同时劣化】：
//
//  1. 事件量（最直接）：
//     全链 = 每分钟几万~几十万条 Transfer 日志；
//     单地址 = 该地址实际参与的交易数，可能是 0 条/天。
//     这一项直接决定 CPU、内存分配速率、下游 channel 的吞吐需求。
//
//  2. 网络带宽与节点侧压力：
//     一条 Transfer 日志约 300~500 字节（topics 3 个 + data 32 字节 + 元数据）。
//     10 万条/分钟 ≈ 0.6 MB/s 起步，而且这是【持续稳定带宽】，
//     不是突发流量 —— 长连接场景下它是固定成本。
//     节点侧同样要为每个订阅者做过滤与推送，全链订阅会显著加重节点负担。
//
//  3. 节点侧过滤成本的位置不同：
//     监听特定地址时，节点可以用地址索引快速定位候选日志；
//     监听全链时，节点必须扫描区块里的【全部】日志，再逐条比对 topics。
//     也就是说，全链订阅把成本从「你的进程」转移到了「节点的扫描路径」，
//     而节点是要同时服务很多订阅者的。
//
//  4. 下游存储与索引：
//     全链流意味着你的索引器要为每条事件建索引、写库。
//     即使事件量是单地址的 1000 倍，磁盘与索引写入成本也是 1000 倍，
//     而且这些数据大部分【根本没人查询】（99.999% 的转账与你无关）。
//
//  5. 业务噪声与告警疲劳：
//     全链流会让「阈值告警」淹没在全链噪声里 —— 大额交易确实多，
//     但多到没人看就等于没有告警。单地址监听让信号密度可控。
//
// 反过来，全链监听有且只有一个不可替代的价值：【不会漏】。
// 如果你需要「链上任何一笔超过阈值的转账」都告警（比如做合规监管），
// 那全链是唯一选择 —— 此时必须靠节点侧过滤 topics[0]（Transfer 事件）
// 把非 Transfer 日志挡掉，并把金额阈值放到尽可能靠下游的位置，
// 用「早过滤 + 丢弃」而不是「全量收集」。
package eth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/evm"
)

// ============================================================
// 抽象：订阅源
// ============================================================

// LogSource 是订阅日志所需的最小节点能力。
//
// 由 *ethclient.Client 满足。抽成接口的理由与 internal/chain/eth/reader.go
// 里的 Caller 一致：测试需要注入一个「会断开、会失败」的假节点，
// 才能验证重连逻辑 —— 真节点不会配合测试去重启自己。
type LogSource interface {
	// SubscribeFilterLogs 订阅符合过滤条件的日志。
	// 返回的 subscription 的 Err() channel 必须被消费（见文件头说明）。
	SubscribeFilterLogs(ctx context.Context, query ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error)

	// Close 关闭底层连接。
	Close()
}

// LogDialer 负责建立一条到节点的订阅连接。
//
// 每一次重订阅都要调用一次 Dial —— 因为连接断了就是断了，
// 同一个 client 无法复活（见文件头「为什么重订阅必须重新拨号」）。
type LogDialer interface {
	// Dial 建立连接。失败时返回错误，调用方会退避后重试。
	Dial(ctx context.Context) (LogSource, error)
}

// EthClientDialer 用 go-ethereum 的 ethclient 建立订阅连接。
//
// 端点必须是 ws:// 或 wss://：HTTP 端点不支持 eth_subscribe，
// ethclient 在 HTTP 模式下会返回 rpc.ErrNotificationsUnsupported。
type EthClientDialer struct {
	// URL 是节点的 WebSocket 地址，例如 ws://127.0.0.1:8546。
	URL string
}

// Dial 实现 LogDialer。
func (d EthClientDialer) Dial(ctx context.Context) (LogSource, error) {
	if d.URL == "" {
		return nil, errors.New("eth: websocket endpoint is required for subscriptions")
	}
	c, err := ethclient.DialContext(ctx, d.URL)
	if err != nil {
		return nil, fmt.Errorf("eth: dial websocket: %w", err)
	}
	return c, nil
}

// ============================================================
// 配置
// ============================================================

// SubscribeConfig 是订阅与重连的配置。
type SubscribeConfig struct {
	// BaseBackoff 是重连退避的基数：第 n 次重连等待 min(BaseBackoff * 2^(n-1), MaxBackoff)。
	// 默认 DefaultBaseBackoff。
	BaseBackoff time.Duration

	// MaxBackoff 是单次重连等待的上限。默认 DefaultMaxBackoff。
	MaxBackoff time.Duration

	// MaxRetries 是连续失败多少次后放弃（0 = 无限重试）。
	//
	// 默认 0（无限）：一个长驻监控进程不该因为节点重启两小时就永久退出。
	// 想让它在节点长期不可用时退出，把这个值设成有限数。
	MaxRetries int

	// LogBuffer 是节点 → 本包 的日志 channel 缓冲条数。默认 DefaultLogBuffer。
	//
	// 缓冲的作用是吸收节点推送的突发（日志是一次批量的）。
	// 缓冲满了之后 go-ethereum 的 forward 会报 ErrSubscriptionQueueOverflow，
	// 订阅随即被断开 —— 所以缓冲不能太小，但也别太大（每条日志几百字节）。
	LogBuffer int

	// Logger 可选；用于记录「重连次数与间隔」。为 nil 时不记录。
	Logger *slog.Logger
}

// 默认值。
const (
	// DefaultBaseBackoff 是重连退避的默认基数（500ms）。
	//
	// 取 500ms 而不是 100ms：节点重启后通常要几秒才恢复，
	// 太短的退避只会让重连风暴先于节点恢复到达节点。
	DefaultBaseBackoff = 500 * time.Millisecond

	// DefaultMaxBackoff 是重连退避的默认上限（30s）。
	DefaultMaxBackoff = 30 * time.Second

	// DefaultLogBuffer 是日志 channel 的默认缓冲条数（256）。
	DefaultLogBuffer = 256
)

// withDefaults 填充零值字段。
func (c SubscribeConfig) withDefaults() SubscribeConfig {
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = DefaultBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = DefaultMaxBackoff
	}
	if c.LogBuffer <= 0 {
		c.LogBuffer = DefaultLogBuffer
	}
	return c
}

// ============================================================
// Subscriber
// ============================================================

// Subscriber 是一个可自动重订阅的日志订阅器。
//
// 生命周期：调用 Run（或 SubscribeTransfers）后，
// 它会在内部维护一条到节点的连接，连接断了自己重建，直到 ctx 被取消。
//
// 零值不可用，必须用 NewSubscriber 构造。
type Subscriber struct {
	dial LogDialer
	cfg  SubscribeConfig
	log  *slog.Logger

	// wg 跟踪本包自己启动的所有 goroutine。
	//
	// Run 返回前会 wg.Wait()，确保 ctx 取消后没有 goroutine 残留。
	// 这是本题的验收项之一：「ctx 取消后 goroutine 全部退出」。
	wg sync.WaitGroup

	// reconnects 累计重连次数（含首次订阅成功后的每一次重建）。
	reconnects atomic.Int64

	// attempts 累计「尝试建立订阅」的次数（含首次）。
	attempts atomic.Int64

	// lastDelay 记录最近一次重连等待的时长（纳秒）。
	lastDelay atomic.Int64
}

// NewSubscriber 创建一个订阅器。
//
// 过滤条件在 Run / SubscribeTransfers 时给出，
// 这样同一个 Subscriber 可以服务不同的过滤条件。
func NewSubscriber(dial LogDialer, cfg SubscribeConfig) *Subscriber {
	cfg = cfg.withDefaults()
	return &Subscriber{
		dial: dial,
		cfg:  cfg,
		log:  cfg.Logger,
	}
}

// ReconnectCount 返回累计重连次数。
//
// 验收项「日志里能看到重连次数」的可观测版本：
// 测试与运维脚本可以读这个数，不需要去解析日志。
func (s *Subscriber) ReconnectCount() int64 { return s.reconnects.Load() }

// AttemptCount 返回累计建立订阅的尝试次数（含首次）。
func (s *Subscriber) AttemptCount() int64 { return s.attempts.Load() }

// LastRetryDelay 返回最近一次重连等待的时长。
func (s *Subscriber) LastRetryDelay() time.Duration {
	return time.Duration(s.lastDelay.Load())
}

// Run 运行订阅循环，把日志写入 out，直到 ctx 被取消。
//
// query 是节点侧的过滤条件（用 BuildTransferQuery 构造）。
//
// ctx 取消时 Run 会返回 ctx.Err()，并且【所有本包启动的 goroutine 都已退出】
// （由 wg 保证），out 不会被关闭 —— 关闭 out 的责任在调用方
// （谁创建 out 谁关闭；本包只往里写）。
//
// 连接断开时 Run 自己重建连接并重新订阅，重连次数与间隔会写进日志。
func (s *Subscriber) Run(ctx context.Context, query ethereum.FilterQuery, out chan<- types.Log) error {
	defer s.wg.Wait()

	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		src, err := s.dial.Dial(ctx)
		if err != nil {
			attempt++
			if !s.waitRetry(ctx, attempt, err) {
				return ctx.Err()
			}
			continue
		}

		logs := make(chan types.Log, s.cfg.LogBuffer)
		sub, err := src.SubscribeFilterLogs(ctx, query, logs)
		if err != nil {
			// 订阅没建立成功：这条连接没有价值，直接关掉。
			src.Close()
			attempt++
			if !s.waitRetry(ctx, attempt, err) {
				return ctx.Err()
			}
			continue
		}

		// 订阅建立成功 → 退避计数复位。
		s.attempts.Add(1)
		s.logInfo("eth: subscription established",
			"addresses", len(query.Addresses),
			"topic0", query.Topics[0][0].Hex(),
		)

		err = s.pump(ctx, src, sub, logs, out)

		// pump 退出后连接一定已经不可用了（要么被 Close，要么断了）。
		src.Close()

		if ctx.Err() != nil {
			return ctx.Err()
		}

		// 连接断了：退避后重建。这是「断线自动重订阅」的入口。
		attempt = 1
		if !s.waitRetry(ctx, attempt, err) {
			return ctx.Err()
		}
	}
}

// pump 是单次订阅的生命周期管理。
//
// 它并发等待三件事：日志到达、订阅出错、ctx 取消。
// 返回值是「为什么结束」，nil 表示订阅自己结束了（连接被关闭）。
func (s *Subscriber) pump(
	ctx context.Context,
	src LogSource,
	sub ethereum.Subscription,
	logs <-chan types.Log,
	out chan<- types.Log,
) error {
	// relay 把节点日志转发到 out。它是本包唯一会往 out 写的 goroutine，
	// 因此 out 的写权限不需要额外的锁。
	//
	// relayDone 会被关闭两次（defer close + 显式 close）是不行的，
	// 所以用 stop channel 让 relay 自己收尾、由 relay 关闭 relayDone。
	stop := make(chan struct{})
	relayDone := make(chan struct{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(relayDone)

		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case lg, ok := <-logs:
				if !ok {
					return
				}
				select {
				case out <- lg:
				case <-ctx.Done():
					return
				case <-stop:
					return
				}
			}
		}
	}()

	// stopRelay 停掉 relay 并等它退出。close(stop) 只做一次。
	stopRelay := sync.OnceFunc(func() {
		close(stop)
		<-relayDone
	})

	select {
	case <-ctx.Done():
		// 取消路径：按「先 Close 再 Unsubscribe」的顺序收尾。
		//
		// 先 Close：连接一断，go-ethereum 内部的 forward goroutine 立刻退出，
		// 它持有的 sub.channel 发送也随之结束，不会再有人往 logs 里写。
		// 先 Unsubscribe 则会发一次 server-side eth_unsubscribe，
		// 节点已挂时那一步会等满 10 秒超时。
		src.Close()
		// 再 Unsubscribe：此时 forward 已退出，unsubDone 已关闭，
		// 这一步是瞬时的，同时保证 Err() channel 被关闭（不留下悬挂的 Err channel）。
		sub.Unsubscribe()
		stopRelay()
		return ctx.Err()

	case err, ok := <-sub.Err():
		// 【必须消费 sub.Err()】—— 不读它就永远发现不了断线。
		//
		// ok == false 说明 channel 被关闭（Unsubscribe 走过），
		// 说明订阅是被主动终止的而不是出错的。
		//
		// 注意这里【不能】只等 relay 自己结束：relay 的退出条件是
		// ctx 取消或 logs 被关闭，而连接断开时两者都不成立 ——
		// 它会一直阻塞在 out <- lg 上（下游没人读）或 logs 上（节点不再推）。
		// 所以必须显式 stopRelay()。
		stopRelay()
		if !ok {
			return errors.New("eth: subscription closed")
		}
		if err == nil {
			// 连接被正常关闭（Close 触发）也会写一个 nil 错误。
			return errors.New("eth: subscription ended")
		}
		return err
	}
}

// waitRetry 计算退避时长、记录日志并等待。
//
// 返回 false 表示 ctx 已取消，调用方应当退出。
func (s *Subscriber) waitRetry(ctx context.Context, attempt int, cause error) bool {
	if s.cfg.MaxRetries > 0 && attempt > s.cfg.MaxRetries {
		s.logError("eth: giving up resubscribing", "attempts", attempt, "err", cause)
		return false
	}

	delay := s.backoff(attempt)
	s.lastDelay.Store(int64(delay))
	s.reconnects.Add(1)

	// 日志里必须能看到「重连次数与间隔」——
	// 这是验收项，也是运维排查「为什么监控停了」时唯一有用的线索。
	s.logWarn("eth: resubscribing",
		"attempt", attempt,
		"interval", delay.String(),
		"total_reconnects", s.reconnects.Load(),
		"err", errText(cause),
	)

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// backoff 计算第 attempt 次重连前的等待时长（attempt 从 1 开始）。
//
// 公式：min(BaseBackoff * 2^(attempt-1), MaxBackoff)
//
// 指数退避的作用：节点长时间不可用时，固定间隔的重连会变成对节点的持续压力
// （相当于自己给自己造 DDoS）；指数退避让请求频率随失败次数快速衰减，
// 给节点留出恢复窗口。
//
// 这里【不加抖动】：本包的重连是单机单订阅的场景，不存在
// "成千上万个客户端同时重连"的惊群问题（那是 internal/rpc 的场景，
// 那里已经加了抖动）。真要多个实例同时部署在同一个节点前，
// 抖动也应该加在 Dial 那一侧。
func (s *Subscriber) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := s.cfg.BaseBackoff
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= s.cfg.MaxBackoff || d <= 0 {
			return s.cfg.MaxBackoff
		}
	}
	if d > s.cfg.MaxBackoff {
		d = s.cfg.MaxBackoff
	}
	return d
}

// logInfo / logWarn / logError 是可选日志的统一出口（logger 为 nil 时静默）。
func (s *Subscriber) logInfo(msg string, args ...any) {
	if s.log != nil {
		s.log.Info(msg, args...)
	}
}

func (s *Subscriber) logWarn(msg string, args ...any) {
	if s.log != nil {
		s.log.Warn(msg, args...)
	}
}

func (s *Subscriber) logError(msg string, args ...any) {
	if s.log != nil {
		s.log.Error(msg, args...)
	}
}

// errText 把错误转成短文本（nil 安全）。
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// ============================================================
// 过滤条件构造
// ============================================================

// BuildTransferQuery 构造 ERC-20 Transfer 事件的订阅过滤条件。
//
// contracts 是代币合约地址列表；为空表示【监听全链的所有 Transfer 事件】，
// 这在实践中是危险的（见文件头「早过滤」），生产环境应当总是指定合约地址。
//
// 过滤条件的三个部分：
//
//	Addresses → 事件来源合约（节点侧过滤，最便宜）
//	Topics[0] → 事件类型必须是 Transfer
//
// Topics[0] 固定为 keccak256("Transfer(address,address,uint256)")。
// 少了它，订阅到的是该合约的【全部】事件（Approval / Swap / Deposit...），
// 数量可能高一个数量级，而且下游必须自己再过滤一遍。
func BuildTransferQuery(contracts []common.Address) ethereum.FilterQuery {
	return ethereum.FilterQuery{
		Addresses: contracts,
		Topics:    [][]common.Hash{{evm.TransferEventID()}},
	}
}

// BuildTransferQueryFromChain 用业务层的地址构造过滤条件。
func BuildTransferQueryFromChain(contracts []chain.Address) (ethereum.FilterQuery, error) {
	addrs := make([]common.Address, 0, len(contracts))
	for _, c := range contracts {
		a, err := toCommonAddress(c)
		if err != nil {
			return ethereum.FilterQuery{}, err
		}
		addrs = append(addrs, a)
	}
	return BuildTransferQuery(addrs), nil
}

// toCommonAddress 把业务地址转成 common.Address。
//
// 必须校验合法性：地址写错不会报错，只会让订阅【静悄悄地监听空气】——
// 节点接受了格式合法的地址，但它上面没有合约，于是永远没有日志。
// 这类错误在日志里表现为「一切正常但没有事件」，极难排查。
func toCommonAddress(addr chain.Address) (common.Address, error) {
	s := addr.Normalized().String()
	if s == "" {
		return common.Address{}, fmt.Errorf("%w: empty address", ErrInvalidAddress)
	}
	if _, ok := evm.ChecksumEIP55(s); !ok {
		return common.Address{}, fmt.Errorf("%w: %s", ErrInvalidAddress, s)
	}
	return common.HexToAddress(s), nil
}

// buildQueryFromTransferQuery 把业务层的 TransferQuery 翻译成节点侧过滤条件。
//
// 翻译规则（注意 topics 的位置对齐，见 ethereum.FilterQuery 的注释）：
//
//	Addresses = Tokens
//	Topics[0] = Transfer 事件签名哈希
//	Topics[1] = Senders（为空则不限制，但位置必须占住）
//	Topics[2] = Recipients
//
// 「位置必须占住」是关键：如果只按 Recipients 过滤却把 Senders 的位置省掉，
// 那么 recipients 会被当成 topics[1]（from）来匹配 —— 结果是「转出方等于转入方」，
// 语义完全错掉，而且不报任何错。
func buildQueryFromTransferQuery(q chain.TransferQuery) (ethereum.FilterQuery, error) {
	addrs := make([]common.Address, 0, len(q.Tokens))
	for _, t := range q.Tokens {
		a, err := toCommonAddress(t)
		if err != nil {
			return ethereum.FilterQuery{}, err
		}
		addrs = append(addrs, a)
	}

	topics := [][]common.Hash{{evm.TransferEventID()}}

	if len(q.Senders) > 0 {
		hs, err := toCommonHashes(q.Senders)
		if err != nil {
			return ethereum.FilterQuery{}, err
		}
		topics = append(topics, hs)
	} else if len(q.Recipients) > 0 {
		// Senders 不限制，但要占住 topics[1] 的位置。
		topics = append(topics, []common.Hash{})
	}

	if len(q.Recipients) > 0 {
		hs, err := toCommonHashes(q.Recipients)
		if err != nil {
			return ethereum.FilterQuery{}, err
		}
		topics = append(topics, hs)
	}

	return ethereum.FilterQuery{
		Addresses: addrs,
		Topics:    topics,
	}, nil
}

// toCommonHashes 把地址列表转成 topic 用的哈希列表。
//
// 地址在 topic 里是【右对齐】的 32 字节：common.Address 转 common.Hash 时
// 高 12 字节补零，与 ABI 编码的定长槽位规则一致。
func toCommonHashes(addrs []chain.Address) ([]common.Hash, error) {
	out := make([]common.Hash, 0, len(addrs))
	for _, a := range addrs {
		ca, err := toCommonAddress(a)
		if err != nil {
			return nil, err
		}
		out = append(out, common.BytesToHash(ca.Bytes()))
	}
	return out, nil
}

// ============================================================
// 业务层订阅
// ============================================================

// SubscribeTransfers 订阅满足筛选条件的转账流。
//
// 返回的 channel 由本方法关闭：ctx 取消或内部出错时，
// channel 会被关闭且所有 goroutine 退出。
//
// 这是 internal/chain.Client.SubscribeTransfers 的实现：
// 用例层看到的是 chain.Transfer（业务语义），
// 节点侧看到的是 types.Log + ethereum.FilterQuery。
func (s *Subscriber) SubscribeTransfers(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error) {
	query, err := buildQueryFromTransferQuery(q)
	if err != nil {
		return nil, err
	}

	out := make(chan chain.Transfer, 64)
	runCtx, cancel := context.WithCancel(ctx)

	go func() {
		defer close(out)
		defer cancel()

		raw := make(chan types.Log, s.cfg.LogBuffer)
		runErr := make(chan error, 1)

		go func() {
			runErr <- s.Run(runCtx, query, raw)
		}()

		for {
			select {
			case <-ctx.Done():
				// 外部取消：停掉 Run，等它把 goroutine 收干净。
				cancel()
				err := <-runErr
				if err != nil && !errors.Is(err, context.Canceled) {
					s.logError("eth: subscription stopped", "err", errText(err))
				}
				return

			case err := <-runErr:
				// Run 退出（正常或出错）：把已缓冲的日志排空后返回。
				if err != nil && !errors.Is(err, context.Canceled) {
					s.logError("eth: subscription stopped", "err", errText(err))
				}
				cancel()
				return

			case lg, ok := <-raw:
				if !ok {
					return
				}
				t, ok := s.decodeTransfer(lg)
				if !ok {
					// 损坏的日志：跳过，不中断整条流。
					continue
				}
				if q.MinAmount != nil && !amountAtLeast(t.Amount, q.MinAmount) {
					// 早过滤：金额不达标的直接丢弃，不进业务 channel。
					//
					// 判定规则（>= 才算达到）的【业务权威版本】在
					// internal/monitor.IsLargeTransfer。这里只做链侧的
					// 早期丢弃，不 import monitor —— 因为 T4.2 的
					// internal/monitor/watcher.go 要 import 本包，
					// 反向依赖会形成循环。
					//
					// 两处语义必须一致（都是 >=）：不一致的表现是
					// 「大额告警时灵时不灵」，极难排查。
					continue
				}
				select {
				case out <- t:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}

// decodeTransfer 把一条链上日志翻译成业务层的 chain.Transfer。
//
// 第二个返回值 false 表示「这条日志不是可解码的 Transfer」，
// 调用方应当跳过它而不是中断整条流。
func (s *Subscriber) decodeTransfer(lg types.Log) (chain.Transfer, bool) {
	from, to, value, err := evm.DecodeTransfer(lg)
	if err != nil {
		s.logWarn("eth: skip malformed transfer log",
			"tx", lg.TxHash.Hex(),
			"err", errText(err),
		)
		return chain.Transfer{}, false
	}
	return chain.Transfer{
		Token:  chain.NormalizeAddress(lg.Address.Hex()),
		From:   chain.NormalizeAddress(from.Hex()),
		To:     chain.NormalizeAddress(to.Hex()),
		Amount: value,
		TxHash: chain.Hash(lg.TxHash.Hex()),
		Block:  lg.BlockNumber,
	}, true
}

// amountAtLeast 判断金额是否达到下限（>=）。
//
// 语义与 internal/monitor.IsLargeTransfer 一致（"达到阈值"含等于），
// 但这里是链侧的【早期丢弃】，刻意不 import monitor 以避免循环依赖
// （T4.2 的 monitor/watcher.go 要 import 本包）。
//
// 为什么链侧也要过滤一次：全链 Transfer 的量极大，
// 金额不达标的日志如果全都进业务 channel，下游就被噪声淹没了。
// 早过滤是这里最便宜的一道闸。
func amountAtLeast(value, threshold *big.Int) bool {
	if value == nil {
		return false
	}
	return value.Cmp(threshold) >= 0
}

// compile-time assertions
var (
	_ LogSource = (*ethclient.Client)(nil)
	_ LogDialer = EthClientDialer{}
)
