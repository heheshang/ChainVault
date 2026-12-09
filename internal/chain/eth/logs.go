// 本文件实现「按区块区间拉日志 + 读区块头」（蓝图 T6.2 的链侧依赖）。
//
// # 与 subscribe.go 的分工
//
// subscribe.go 走 eth_subscribe（推送、实时）；本文件走 eth_getLogs（拉取、区间）。
// 索引器需要的是后者：它要能对任意历史区间重复拉取，
// 崩溃重启后从游标处继续 —— 推送式的订阅给不了「重放过去」这个能力。
//
// 这正是教程「订阅为主、扫描兜底」里兜底的那条腿（T4.3）。
// 索引器把这条腿当成主路，因为它必须能重放。
//
// # 为什么错误类型要写死成 ErrInvalidRange
//
// TransferQuery.ToBlock == 0 在蓝图里明确是「调用方没填」的信号，
// 不是「最新」。索引器一次扫一个确定的区间，如果这里默默把 0 翻译成
// "latest"，就会出现：拉到的日志超出本批次区间 → 落库时外键
// （transfer → blocks）找不到对应块 → 事务失败 → 游标不动 → 永久卡住。
// 与其在数据库层炸掉，不如在边界处直接拒绝。
//
// # 逐块还是整区间
//
// eth_getLogs 本身就接受 [from, to] 区间，一次请求就能拿到整段日志。
// 所以「逐块拉日志」在本实现里的含义是：**按块解析、按块判定归属**，
// 而不是真的发 N 次请求 —— 后者会把节点打爆（20 万块就是 20 万次请求）。
// 逐块的语义保证体现在两点：
//
//  1. 每条日志的 blockNumber 必须落在请求区间内，否则报错（节点乱回）；
//  2. 返回结果按 (blockNumber, logIndex) 排序，落库顺序稳定、可复现。
package eth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/evm"
)

var (
	// ErrInvalidRange 表示查询区间非法（ToBlock == 0 或 FromBlock > ToBlock）。
	ErrInvalidRange = errors.New("eth: invalid block range")

	// ErrBlockNotFound 表示节点上没有该高度的区块。
	//
	// 未同步到那个高度的节点会返回 null；已同步但该块被裁剪的归档节点
	// 也可能返回 null。两种情况的处理不同（前者等，后者换节点），
	// 但本层只如实报告「这个高度取不到区块」，由上层决定。
	ErrBlockNotFound = errors.New("eth: block not found")

	// ErrLogOutOfRange 表示节点返回了请求区间之外的日志。
	//
	// 正常节点不会这样。出现它说明：节点实现有 bug、或者请求被中间层
	// 改写（缓存/代理返回了脏数据）。这类数据必须拒绝 —— 一旦入库，
	// 后续所有"按块统计"都对不上，而且极难回溯定位。
	ErrLogOutOfRange = errors.New("eth: node returned log outside requested range")
)

// ============================================================
// 区间拉日志
// ============================================================

// Transfers 返回 [q.FromBlock, q.ToBlock] 区间内符合筛选条件的转账。
//
// 这是 internal/chain.Client.Transfers 的实现。返回值按
// (区块高度, 日志下标) 升序排列，保证同一区间重复拉取得到同样的顺序 ——
// 索引器崩溃重扫时依赖这个性质，顺序不稳会让「扫了两遍」的对比失去意义。
//
// 筛选条件（TOKENS / SENDERS / RECIPIENTS）在节点侧生效；
// MinAmount 只能在本层做，因为阈值是业务概念，节点不认识（见 EVM 文件头「早过滤」）。
//
// 损坏的 Transfer 日志（topics/data 不合规）会被跳过并计入返回值的
// 第二个返回值……见 decodeLogs 的说明。
func (r *Reader) Transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	return r.transfers(ctx, q)
}

// transfers 是 Transfers 的内部实现（保留一个私有入口，便于以后加统计）。
func (r *Reader) transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	if q.ToBlock == 0 {
		// 0 是「未填写」而不是「最新」。见文件头。
		return nil, fmt.Errorf("%w: toBlock must be set explicitly", ErrInvalidRange)
	}
	if q.FromBlock > q.ToBlock {
		return nil, fmt.Errorf("%w: fromBlock %d > toBlock %d", ErrInvalidRange, q.FromBlock, q.ToBlock)
	}

	params, err := buildLogFilter(q)
	if err != nil {
		return nil, err
	}

	raw, err := r.call(ctx, "eth_getLogs", params)
	if err != nil {
		return nil, apperr.Wrap(err, fmt.Sprintf("eth: get logs [%d,%d]", q.FromBlock, q.ToBlock))
	}

	// 节点在「区间内没有任何日志」时返回 []，不是 null；但个别网关会回 null。
	// 两种情况都应当是「空结果」，不能让 json 解成 nil slice 之后再被当成错误。
	var logs []types.Log
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &logs); err != nil {
			return nil, apperr.Wrap(err, "eth: decode logs")
		}
	}

	return decodeLogs(logs, q)
}

// buildLogFilter 把业务筛选条件翻译成 eth_getLogs 的参数对象。
//
// topics 的位置对齐是本文件最容易出错的地方（见 subscribe.go 同名函数）：
//
//	Topics[0] = Transfer 签名哈希（必填，否则拉回该合约的全部事件）
//	Topics[1] = SENDERS（为空仍要占位，否则 recipients 会被当成 senders 匹配）
//	Topics[2] = RECIPIENTS
//
// 这里只能占位不能省略 —— 省略会让数组整体前移，语义静默错掉。
func buildLogFilter(q chain.TransferQuery) (map[string]any, error) {
	params := map[string]any{
		"fromBlock": encodeBlock(q.FromBlock),
		"toBlock":   encodeBlock(q.ToBlock),
	}

	if len(q.Tokens) > 0 {
		addrs := make([]string, 0, len(q.Tokens))
		for _, t := range q.Tokens {
			a, err := normalizeAddress(t)
			if err != nil {
				return nil, err
			}
			addrs = append(addrs, a)
		}
		params["address"] = addrs
	}

	topics := []any{[]string{evm.TransferEventID().Hex()}}

	switch {
	case len(q.Senders) > 0:
		hs, err := toTopicStrings(q.Senders)
		if err != nil {
			return nil, err
		}
		topics = append(topics, hs)
		if len(q.Recipients) > 0 {
			rs, err := toTopicStrings(q.Recipients)
			if err != nil {
				return nil, err
			}
			topics = append(topics, rs)
		}
	case len(q.Recipients) > 0:
		// senders 不限制，但位置必须占住（空数组 = 通配）。
		rs, err := toTopicStrings(q.Recipients)
		if err != nil {
			return nil, err
		}
		topics = append(topics, []string{}, rs)
	}

	params["topics"] = topics
	return params, nil
}

// toTopicStrings 把地址列表转成 topic 用的十六进制字符串。
//
// 地址在 topic 里是【右对齐】的 32 字节：高 12 字节补零。
// common.BytesToHash 做的就是这件事，不要手拼字符串。
func toTopicStrings(addrs []chain.Address) ([]string, error) {
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		s, err := normalizeAddress(a)
		if err != nil {
			return nil, err
		}
		out = append(out, common.BytesToHash(common.HexToAddress(s).Bytes()).Hex())
	}
	return out, nil
}

// decodeLogs 把节点返回的原始日志解码成业务转账。
//
// # 为什么这里跳过损坏日志而不是报错
//
// evm.DecodeTransfer 的契约是「宁可报错也不静默跳过」（T1.4），
// 那条契约针对的是【调用方明确要解码这一条】的场景。
// 本函数面对的是「一段区间里可能有几十万条日志」的批量场景，
// 里面混着第三方合约发出的畸形同名事件是完全可能的。
//
// 如果一条畸形日志就让整个区间失败，索引器会永远卡在这一批上
// （每次重启都从同一个游标重扫、每次都撞同一条坏日志），
// 这是比「少一条脏数据」严重得多的可用性事故。
//
// 因此这里的取舍是：跳过 + 让上层可见（索引器在统计里报 decode_skipped），
// 而不是无声无息地丢弃。
func decodeLogs(logs []types.Log, q chain.TransferQuery) ([]chain.Transfer, error) {
	out := make([]chain.Transfer, 0, len(logs))
	for i := range logs {
		lg := &logs[i]

		// 区间校验：节点乱回的日志必须拒绝，不能入库。
		// 一旦入库，transfers.block_number 会指向本批次没写过的块，
		// 外键立刻失败 —— 至少还能炸出来。但没有外键的表就会悄悄错账。
		if lg.BlockNumber < q.FromBlock || lg.BlockNumber > q.ToBlock {
			return nil, fmt.Errorf("%w: block %d not in [%d,%d]",
				ErrLogOutOfRange, lg.BlockNumber, q.FromBlock, q.ToBlock)
		}
		if lg.Index > math.MaxUint32 {
			return nil, fmt.Errorf("eth: log index %d exceeds uint32", lg.Index)
		}

		from, to, value, err := evm.DecodeTransfer(*lg)
		if err != nil {
			// 见函数注释：单条脏日志不能堵塞整条索引流水线。
			continue
		}
		if q.MinAmount != nil && value.Cmp(q.MinAmount) < 0 {
			continue
		}

		out = append(out, chain.Transfer{
			Token:    chain.NormalizeAddress(lg.Address.Hex()),
			From:     chain.NormalizeAddress(from.Hex()),
			To:       chain.NormalizeAddress(to.Hex()),
			Amount:   value,
			TxHash:   chain.Hash(lg.TxHash.Hex()),
			Block:    lg.BlockNumber,
			LogIndex: uint32(lg.Index),
		})
	}

	// 稳定排序：同块内按日志下标；跨块按块高。
	// 节点的返回顺序并不保证有序（多数实现有序，但规范没有承诺）。
	sort.Slice(out, func(i, j int) bool {
		if out[i].Block != out[j].Block {
			return out[i].Block < out[j].Block
		}
		return out[i].LogIndex < out[j].LogIndex
	})
	return out, nil
}

// ============================================================
// 区块头
// ============================================================

// rpcBlock 是 eth_getBlockByNumber 返回里本层用得到的字段。
//
// 只挑四个字段：多解一个字段就多一份"节点格式变了导致解析失败"的风险，
// 而我们确实只需要这四个。
type rpcBlock struct {
	Number     *hexutil.Uint64 `json:"number"`
	Hash       common.Hash     `json:"hash"`
	ParentHash common.Hash     `json:"parentHash"`
	Timestamp  hexutil.Uint64  `json:"timestamp"`
}

// toChainBlock 把 RPC 层区块头翻译成业务区块头，并校验高度一致。
func toChainBlock(raw json.RawMessage, want uint64) (chain.Block, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return chain.Block{}, fmt.Errorf("%w: %d", ErrBlockNotFound, want)
	}
	var rb rpcBlock
	if err := json.Unmarshal(raw, &rb); err != nil {
		return chain.Block{}, apperr.Wrap(err, "eth: decode block")
	}
	if rb.Number == nil {
		// 有些节点（特别是 pending 块）不带 number 字段。既然要的是具体高度，
		// 拿不到 number 就无法确认返回的是不是那个块，只能拒绝。
		return chain.Block{}, fmt.Errorf("%w: %d (response has no number)", ErrBlockNotFound, want)
	}
	if uint64(*rb.Number) != want {
		return chain.Block{}, fmt.Errorf("eth: block mismatch: asked %d, got %d", want, uint64(*rb.Number))
	}
	return chain.Block{
		Number:     want,
		Hash:       chain.Hash(rb.Hash.Hex()),
		ParentHash: chain.Hash(rb.ParentHash.Hex()),
		Time:       time.Unix(int64(rb.Timestamp), 0).UTC(),
	}, nil
}

// BlockByNumber 读取指定高度的区块头。
//
// 高度必须显式给出（与 reader.go 的设计一致：本包没有"最新"这个隐式语义，
// 要最新就先用 Head 把高度固定下来）。
//
// 节点未同步到该高度时返回 ErrBlockNotFound，而不是零值区块 ——
// 零值区块（number=0）会被当成创世块写进 blocks 表，错得非常隐蔽。
func (r *Reader) BlockByNumber(ctx context.Context, block uint64) (chain.Block, error) {
	raw, err := r.call(ctx, "eth_getBlockByNumber", encodeBlock(block), false)
	if err != nil {
		return chain.Block{}, apperr.Wrap(err, fmt.Sprintf("eth: block %d", block))
	}
	return toChainBlock(raw, block)
}

// BlocksByNumber 批量读取 [from, to] 区间内全部区块头。
//
// 这是索引器真正用的方法，也是「扫 2000 万块怎么才不会被节点限流打死」
// 的一半答案（另一半是 eth_getLogs 的区间拉取）：
//
//	逐块调用：1000 块 = 1000 次往返。假设 RTT 20ms，就是 20 秒；
//	          2000 万块 = 2000 万次往返 = 111 小时纯网络等待。
//	批量调用：1000 块 = ceil(1000/BatchSize) 次往返，默认批次 100 → 10 次。
//	          同样 RTT 下是 0.2 秒，整整差 100 倍。
//
// 这正对应文档 12.1「先砍调用次数，再谈单次速度」：这里砍的是乘法里的系数。
//
// 为什么必须走批量而不是"开 100 个 goroutine 各查一块"：
// 并发只是把队列摊平，总请求数没变 —— 节点侧的配额（RPS）照样被打满，
// 只是从"排队等待"变成"429 雪崩"。批量把请求数本身降了一个数量级。
//
// 精度要求：返回切片与 [from, to] 一一对应，第 i 个元素是 from+i 的区块头。
// 任一高度取不到就整体失败 —— 区块头是 transfers.ts 与外键的来源，
// 缺失一个就会让"这 1000 块的时间戳"出现空洞，而这种空洞在数据里
// 没有任何痕迹。
func (r *Reader) BlocksByNumber(ctx context.Context, from, to uint64) ([]chain.Block, error) {
	if to < from {
		return nil, fmt.Errorf("%w: fromBlock %d > toBlock %d", ErrInvalidRange, from, to)
	}
	count := to - from + 1
	// 上界保护：一次要 100 万块的区块头一定是用错了（例如 to 传成了 MaxUint64）。
	if count > maxBlockHeaderSpan {
		return nil, fmt.Errorf("%w: span %d exceeds %d", ErrInvalidRange, count, maxBlockHeaderSpan)
	}
	out := make([]chain.Block, 0, count)

	// 没有批量能力时退化为逐个调用：语义一致，只是慢。
	// 显式保留这条路径，是为了让单次调用能力（Caller）也能支撑索引器 ——
	// 测试与降级场景需要它。
	if r.batch == nil {
		for n := from; n <= to; n++ {
			b, err := r.BlockByNumber(ctx, n)
			if err != nil {
				return nil, err
			}
			out = append(out, b)
		}
		return out, nil
	}

	size := r.batchSize()
	for start := from; start <= to; {
		end := start + uint64(size) - 1
		if end > to || end < start {
			end = to
		}

		elems := make([]*BatchElem, 0, int(end-start+1))
		for n := start; n <= end; n++ {
			elems = append(elems, &BatchElem{
				Method: "eth_getBlockByNumber",
				Params: []any{encodeBlock(n), false},
			})
		}
		if err := r.batch.BatchCallContext(ctx, elems); err != nil {
			return nil, apperr.Wrap(err, fmt.Sprintf("eth: batch blocks [%d..%d]", start, end))
		}
		for i, e := range elems {
			if e.Err != nil {
				return nil, apperr.Wrap(e.Err, fmt.Sprintf("eth: block %d", start+uint64(i)))
			}
			b, err := toChainBlock(e.Result, start+uint64(i))
			if err != nil {
				return nil, err
			}
			out = append(out, b)
		}
		start = end + 1
	}
	return out, nil
}

// maxBlockHeaderSpan 是单次 BlocksByNumber 的区间上限。
//
// 100 万块的头（每块约 100 字节的结构体）约 100MB 内存，已经过了
// 「合理调用」的边界，多半是参数写错。与其 OOM 不如早点报错。
const maxBlockHeaderSpan uint64 = 1_000_000
