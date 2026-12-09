// 本文件定义 eth 包自己的交易视图与解码逻辑。
//
// # 为什么不直接用 go-ethereum 的 types.Transaction
//
// 用例层（internal/chain）刻意不出现任何 SDK 类型，
// 实现层（internal/chain/eth）本来可以用 SDK —— 但这里仍然自己解码，
// 原因有三：
//
//  1. **控制面**。我们只需要 nonce / from / to / value / 区块号这几个字段，
//     而 types.Transaction 的 JSON 解码要求 v、r、s 或 yParity 齐全，
//     对某些节点返回的简化交易对象会直接报错。
//  2. **从地址不需要恢复签名**。types.Sender 需要链 ID 与签名恢复，
//     节点返回的 from 字段比本地恢复更可信（节点自己知道）。
//  3. **避免把 SDK 的演进风险引入领域层**。链的交易格式在变
//     （EIP-1559、blob、setcode），自己解码可以按需扩展而不动上层。
//
// # 解码的容错原则
//
// 缺字段 = 该字段在这个节点/这个交易上不存在，不等于整个解码失败。
// 只有"整体不是一个交易对象"（null / 类型不对）才算失败。
package eth

import (
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common/hexutil"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
)

// Transaction 是链上一笔交易的业务视图。
//
// 字段全部是「链上确定的事实」，不含任何本地推导：
// From 取自节点返回的 from 字段（节点自己知道，不用本地恢复签名）。
type Transaction struct {
	// Hash 是交易哈希。
	Hash chain.Hash
	// From 是发起地址（节点返回）。
	From chain.Address
	// To 是接收地址；合约创建交易为空。
	To chain.Address
	// Nonce 是发起方在被打包时的交易计数。
	Nonce uint64
	// Value 是转账金额（最小单位整数）。
	Value *big.Int
	// Gas 是 gas 上限。
	Gas uint64
	// GasPrice 是 gas 价格（最小单位整数）。
	// 对 EIP-1559 交易这是 legacy gasPrice 字段，可能为 0；
	// 真实费用应以 maxFeePerGas / maxPriorityFeePerGas 为准。
	GasPrice *big.Int
	// Block 是这笔交易所在区块高度；还在 mempool 时为 0。
	Block uint64
	// Pending 为 true 表示这笔交易还在 mempool，尚未上链。
	//
	// 这时 Block 为 0 且 BlockHash 为空 —— 判断"是否已上链"看这个字段。
	Pending bool
	// Index 是交易在区块内的位置；未上链时为 0。
	Index uint64
}

// rpcTransaction 是 eth_getTransactionByHash 的响应结构。
//
// 只声明我们关心的字段，其余字段（blockHash、r、s、v、input 等）
// 由 encoding/json 自动忽略。
type rpcTransaction struct {
	Hash             *string         `json:"hash"`
	From             *string         `json:"from"`
	To               *string         `json:"to"`
	Nonce            *hexutil.Uint64 `json:"nonce"`
	Value            *hexutil.Big    `json:"value"`
	Gas              *hexutil.Uint64 `json:"gas"`
	GasPrice         *hexutil.Big    `json:"gasPrice"`
	BlockNumber      *hexutil.Uint64 `json:"blockNumber"`
	TransactionIndex *hexutil.Uint64 `json:"transactionIndex"`
}

// decodeTransaction 把 eth_getTransactionByHash 的结果解码成 Transaction。
//
// 查不到交易时节点返回 JSON null —— 这不是错误，而是
// "这个哈希在这条链上不存在（或节点还没同步到）"。
// 本包统一返回 apperr.ErrTransactionNotFound，让调用方能区分
// 「查不到」与「节点挂了」。
func decodeTransaction(raw json.RawMessage) (*Transaction, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty result", apperr.ErrTransactionNotFound)
	}

	// 先看是不是 JSON null。
	var probe any
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, apperr.Wrap(err, "eth: decode transaction envelope")
	}
	if probe == nil {
		return nil, fmt.Errorf("%w: hash not known to node", apperr.ErrTransactionNotFound)
	}

	var rt rpcTransaction
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, apperr.Wrap(err, "eth: decode transaction")
	}

	tx := &Transaction{
		Value:    new(big.Int),
		GasPrice: new(big.Int),
	}

	if rt.Hash != nil {
		tx.Hash = chain.Hash(*rt.Hash)
	}
	if rt.From != nil {
		tx.From = chain.NormalizeAddress(*rt.From)
	}
	if rt.To != nil {
		tx.To = chain.NormalizeAddress(*rt.To)
	}
	if rt.Nonce != nil {
		tx.Nonce = uint64(*rt.Nonce)
	}
	if rt.Value != nil {
		if v := rt.Value.ToInt(); v != nil {
			tx.Value = v
		}
	}
	if rt.Gas != nil {
		tx.Gas = uint64(*rt.Gas)
	}
	if rt.GasPrice != nil {
		if v := rt.GasPrice.ToInt(); v != nil {
			tx.GasPrice = v
		}
	}
	if rt.TransactionIndex != nil {
		tx.Index = uint64(*rt.TransactionIndex)
	}

	// blockNumber 缺失 = 还在 mempool。
	// 这是判断"是否已上链"唯一可靠的信号（blockHash 也可能缺失）。
	if rt.BlockNumber != nil {
		tx.Block = uint64(*rt.BlockNumber)
	} else {
		tx.Pending = true
	}

	return tx, nil
}
