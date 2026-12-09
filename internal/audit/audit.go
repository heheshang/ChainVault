// Package audit 提供「本期是否收过款」这类链上资金流入的判定用例。
//
// # 为什么这个包单独存在
//
// 它是 internal/chain.Client 这个接口的【真实使用方】：
//
//  1. 判定逻辑只依赖 chain.Client 这个窄接口，不依赖任何节点 SDK。
//  2. 测试时注入 chain.Fake，整套用例测试零网络调用。
//  3. 将来换节点供应商，只需换 internal/chain/eth 里的实现，
//     本包的代码一行不改。
//
// # 「本期」的定义
//
// 本包把「本期」定义为一段【显式的区块区间】[fromBlock, toBlock]，
// 而不是「最近 24 小时」这类墙上时间。理由：区块区间可以复现、
// 可以被重跑、可以写进账本做审计；墙上时间会随重跑而漂移，
// 同一笔判定两次可能得到不同答案。
//
// 上游（谁决定区间是多久）是业务/配置的职责；
// 本包只负责在给定区间内做判定。
package audit

import (
	"context"
	"fmt"
	"math/big"

	"github.com/kiven/chain/vault/internal/chain"
)

// Checker 是资金流入判定器。
//
// 它持有的是接口 chain.Client，而不是某个具体实现 ——
// 这正是接口放在用例层带来的直接收益：
// 换成 chain.Fake 就能测，换成别家节点的实现也能跑，业务逻辑不变。
type Checker struct {
	client chain.Client
}

// NewChecker 构造判定器。client 不得为 nil。
func NewChecker(client chain.Client) *Checker {
	return &Checker{client: client}
}

// Receipt 是「某地址在某区间内的收款情况」。
type Receipt struct {
	// Received 表示区间内是否至少收到过一笔。
	Received bool
	// Count 是收到的转账笔数。
	Count int
	// Total 是收到的金额合计（最小单位整数）。
	Total *big.Int
	// FromBlock / ToBlock 是本次判定的区间（含两端）。
	FromBlock uint64
	ToBlock   uint64
}

// ReceivedInRange 判断 addr 在 [fromBlock, toBlock] 区间内是否收过款。
//
// 语义要点：
//
//  1. 区间必须显式给出。ToBlock 为 0 视为非法（"0" 没有业务含义，
//     真实块高从 1 开始），直接报错而不是当成"最新"。
//  2. 只统计【转入】该地址的转账（q.Recipients = [addr]）。
//     转出不算"收过款"。
//  3. 区间内没有匹配项 → Received=false，不是错误。
//  4. 节点错误原样向上传播，调用方决定重试还是告警。
//
// 返回的 Receipt 里同时带上笔数与金额合计，便于上层做阈值判断
// （"收到过款"与"收到够多的款"是两件事）。
func (c *Checker) ReceivedInRange(ctx context.Context, addr chain.Address, fromBlock, toBlock uint64) (Receipt, error) {
	if toBlock == 0 || fromBlock > toBlock {
		return Receipt{}, fmt.Errorf("audit: invalid block range [%d, %d]", fromBlock, toBlock)
	}

	addr = addr.Normalized()

	transfers, err := c.client.Transfers(ctx, chain.TransferQuery{
		Recipients: []chain.Address{addr},
		FromBlock:  fromBlock,
		ToBlock:    toBlock,
	})
	if err != nil {
		return Receipt{}, fmt.Errorf("audit: query transfers: %w", err)
	}

	total := new(big.Int)
	count := 0
	for _, t := range transfers {
		if t.To != addr {
			// 防御性过滤：实现层若不严格按 Recipients 过滤，
			// 这里保证统计口径仍然只算转入该地址的转账。
			continue
		}
		count++
		if t.Amount != nil {
			total.Add(total, t.Amount)
		}
	}

	return Receipt{
		Received:  count > 0,
		Count:     count,
		Total:     total,
		FromBlock: fromBlock,
		ToBlock:   toBlock,
	}, nil
}

// ReceivedSinceHead 判断 addr 从 fromBlock 到【链当前最新高度】之间是否收过款。
//
// 这里的"最新"是通过 Head 拿到的【具体块高】，而不是把 nil 传给节点。
// 先取 Head 再把那个块高传下去，保证这次判定的区间两端都是确定的数字，
// 区间内结果可复现（链再前进也不会改变这次判定的答案）。
//
// 代价：区间是"取 Head 那一刻"的区间，链上随后发生的转账不在内。
// 需要包含最新几笔时，应在 Head 之后再做一次增量查询。
func (c *Checker) ReceivedSinceHead(ctx context.Context, addr chain.Address, fromBlock uint64) (Receipt, error) {
	head, err := c.client.Head(ctx)
	if err != nil {
		return Receipt{}, fmt.Errorf("audit: get head: %w", err)
	}
	if head == 0 {
		// 链上还没有任何区块（全新私链的正常状态），区间为空。
		return Receipt{FromBlock: fromBlock, ToBlock: 0}, nil
	}
	return c.ReceivedInRange(ctx, addr, fromBlock, head)
}
