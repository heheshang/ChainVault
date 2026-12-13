// Package eth 提供基于 go-ethereum 的以太坊链实现。
package eth

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/kiven/chain/vault/internal/apperr"
)

// ============================================================
// 错误
// ============================================================

// ErrTxStatusUnknown 表示交易状态在轮询超时内无法确定。
//
// 超时后把错误抛给对账层，不无限等。
var ErrTxStatusUnknown = errors.New("eth: tx status unknown after timeout")

// ============================================================
// 交易四阶段状态
// ============================================================

// TxStatus 交易广播后的四阶段状态。
//
//	Pending   → 已进 mempool，尚未被打包
//	Included  → 已被某个块打包（有 receipt 但确认数不足）
//	Confirmed → 确认数达到 N，但未到 Finalized
//	Finalized → 达到最终确认深度
type TxStatus int

const (
	// TxStatusPending 交易在池里，receipt == nil && err == nil。
	TxStatusPending TxStatus = iota
	// TxStatusIncluded 交易已上链，但确认数 < N。
	TxStatusIncluded
	// TxStatusConfirmed 确认数 >= N 但 < FinalizedDepth。
	TxStatusConfirmed
	// TxStatusFinalized 确认数 >= FinalizedDepth。
	TxStatusFinalized
)

func (s TxStatus) String() string {
	switch s {
	case TxStatusPending:
		return "Pending"
	case TxStatusIncluded:
		return "Included"
	case TxStatusConfirmed:
		return "Confirmed"
	case TxStatusFinalized:
		return "Finalized"
	default:
		return "Unknown"
	}
}

// DefaultConfirmedDepth 达到多少确认数算 Confirmed。
const DefaultConfirmedDepth = 1

// DefaultFinalizedDepth 达到多少确认数算 Finalized。
const DefaultFinalizedDepth = 12

// ============================================================
// Sender 抽象
// ============================================================

// TxSender 广播交易的最小能力。
type TxSender interface {
	// SendTransaction 广播一笔已签名的交易。
	// 返回 nil 代表进池成功；already known 会翻译成 apperr.ErrAlreadyKnown。
	SendTransaction(ctx context.Context, tx *types.Transaction) error
}

// ReceiptFetcher 查询收据的最小能力。
type ReceiptFetcher interface {
	TransactionReceipt(ctx context.Context, hash common.Hash) (*types.Receipt, error)
}

// BlockNumberReader 查询当前链高度的最小能力。
type BlockNumberReader interface {
	BlockNumber(ctx context.Context) (uint64, error)
}

// ============================================================
// SendTx：广播
// ============================================================

// SendTx 广播一笔已签名的交易。
//
// 关键语义：SendTransaction 只代表"进池"，不代表上链。
// - 返回 nil：进池成功，接下来要轮询 receipt。
// - 返回 ErrAlreadyKnown：交易已在池里，不重试，转去查池子/收据。
func SendTx(ctx context.Context, sender TxSender, tx *types.Transaction) error {
	if sender == nil {
		return fmt.Errorf("eth: nil sender")
	}
	if tx == nil {
		return fmt.Errorf("eth: nil transaction")
	}
	err := sender.SendTransaction(ctx, tx)
	if err == nil {
		return nil
	}
	// already known：不重试，转去查池子
	if errors.Is(err, apperr.ErrAlreadyKnown) {
		slog.InfoContext(ctx, "tx already known, skip retry, will poll receipt",
			"hash", tx.Hash().Hex())
		return apperr.ErrAlreadyKnown
	}
	return err
}

// ============================================================
// WaitReceipt：先密后疏轮询
// ============================================================

// WaitReceipt 轮询交易收据，直到达到 Finalized 或超时。
//
// 轮询间隔：1s → 3s → 10s（先密后疏）。
// 超时后返回 ErrTxStatusUnknown，交给对账，不无限等。
//
// receipt == nil && err == nil 是正常态（还在池里），不是失败。
func WaitReceipt(ctx context.Context, fetcher ReceiptFetcher, headReader BlockNumberReader, hash common.Hash, timeout time.Duration) (TxStatus, *types.Receipt, error) {
	if fetcher == nil {
		return TxStatusPending, nil, fmt.Errorf("eth: nil receipt fetcher")
	}
	if timeout <= 0 {
		return TxStatusPending, nil, fmt.Errorf("eth: timeout must be > 0")
	}

	deadline := time.Now().Add(timeout)
	intervals := []time.Duration{1 * time.Second, 3 * time.Second, 10 * time.Second}
	idx := 0

	for {
		// 先查收据
		receipt, err := fetcher.TransactionReceipt(ctx, hash)
		if err != nil && !errors.Is(err, apperr.ErrTransactionNotFound) {
			// 真正的节点错误
			return TxStatusPending, nil, err
		}
		if receipt != nil {
			// 已上链，计算确认数
			status := TxStatusIncluded
			if headReader != nil {
				head, herr := headReader.BlockNumber(ctx)
				if herr == nil && head >= receipt.BlockNumber.Uint64() {
					confs := head - receipt.BlockNumber.Uint64() + 1
					if confs >= DefaultFinalizedDepth {
						status = TxStatusFinalized
					} else if confs >= DefaultConfirmedDepth {
						status = TxStatusConfirmed
					}
				}
			}
			slog.InfoContext(ctx, "tx status", "hash", hash.Hex(), "status", status.String())
			if status == TxStatusFinalized {
				return status, receipt, nil
			}
			// 未到 Finalized，继续轮询
		} else {
			// receipt == nil && err == nil：还在池里，正常态
			slog.DebugContext(ctx, "tx still pending in pool", "hash", hash.Hex())
		}

		// 检查超时
		if time.Now().After(deadline) {
			return TxStatusPending, nil, ErrTxStatusUnknown
		}

		// 等待下一个间隔
		wait := intervals[idx]
		if idx < len(intervals)-1 {
			idx++
		}
		select {
		case <-ctx.Done():
			return TxStatusPending, nil, ctx.Err()
		case <-time.After(wait):
		}
		if time.Now().After(deadline) {
			return TxStatusPending, nil, ErrTxStatusUnknown
		}
	}
}

// ============================================================
// 便捷：把 chain.Hash 转 common.Hash
// ============================================================

// ChainIDChecker 校验节点 chainID 的最小能力。
type ChainIDChecker interface {
	ChainID(ctx context.Context) (*big.Int, error)
}

// VerifyChainID 广播前校验目标节点 eth_chainId 与配置一致。
func VerifyChainID(ctx context.Context, checker ChainIDChecker, expected int64) error {
	if checker == nil {
		return fmt.Errorf("eth: nil chain id checker")
	}
	got, err := checker.ChainID(ctx)
	if err != nil {
		return fmt.Errorf("eth: chain id: %w", err)
	}
	if got.Int64() != expected {
		return fmt.Errorf("eth: chain id mismatch: node=%d config=%d", got.Int64(), expected)
	}
	return nil
}

// SpeedUp 同 nonce、更高 gas（至少 +10%），重签重发。
func SpeedUp(ctx context.Context, sender TxSender, orig *types.Transaction, key *ecdsa.PrivateKey, chainID int64, extraTip *big.Int) (*types.Transaction, error) {
	if orig == nil {
		return nil, fmt.Errorf("eth: nil original tx")
	}
	if key == nil {
		return nil, fmt.Errorf("eth: nil private key")
	}
	// 只允许替换自己签出的交易：否则会用我们的 nonce 覆盖别人的交易。
	if from, err := SenderFromTx(orig, chainID); err == nil && from != AddressFromKey(key) {
		return nil, fmt.Errorf("eth: tx sender %s is not ours (%s)", from.Hex(), AddressFromKey(key).Hex())
	}
	tip := new(big.Int).Set(orig.GasTipCap())
	if extraTip != nil && extraTip.Cmp(tip) > 0 {
		tip = new(big.Int).Set(extraTip)
	}
	minTip := new(big.Int).Mul(orig.GasTipCap(), big.NewInt(110))
	minTip.Quo(minTip, big.NewInt(100))
	if tip.Cmp(minTip) < 0 {
		tip = minTip
	}
	feeCap := new(big.Int).Set(orig.GasFeeCap())
	minFee := new(big.Int).Mul(orig.GasFeeCap(), big.NewInt(110))
	minFee.Quo(minFee, big.NewInt(100))
	if feeCap.Cmp(minFee) < 0 {
		feeCap = minFee
	}

	to := orig.To()
	spec := TxBuildSpec{
		ChainID:   big.NewInt(chainID),
		Nonce:     orig.Nonce(),
		To:        to,
		Value:     new(big.Int).Set(orig.Value()),
		GasLimit:  orig.Gas(),
		GasFeeCap: feeCap,
		GasTipCap: tip,
		Data:      orig.Data(),
	}
	tx := BuildDynamicFeeTx(spec)
	signed, err := Sign(tx, key, chainID)
	if err != nil {
		return nil, err
	}
	if err := SendTx(ctx, sender, signed); err != nil {
		return nil, err
	}
	return signed, nil
}

// Cancel 同 nonce、to=self、value=0、更高 gas。
func Cancel(ctx context.Context, sender TxSender, orig *types.Transaction, key *ecdsa.PrivateKey, chainID int64, self *common.Address) (*types.Transaction, error) {
	if orig == nil {
		return nil, fmt.Errorf("eth: nil original tx")
	}
	if key == nil {
		return nil, fmt.Errorf("eth: nil private key")
	}
	if self == nil {
		return nil, fmt.Errorf("eth: nil self address")
	}
	// 同 SpeedUp：只允许取消自己签出的交易。
	if from, err := SenderFromTx(orig, chainID); err == nil && from != AddressFromKey(key) {
		return nil, fmt.Errorf("eth: tx sender %s is not ours (%s)", from.Hex(), AddressFromKey(key).Hex())
	}
	tip := new(big.Int).Mul(orig.GasTipCap(), big.NewInt(110))
	tip.Quo(tip, big.NewInt(100))
	feeCap := new(big.Int).Mul(orig.GasFeeCap(), big.NewInt(110))
	feeCap.Quo(feeCap, big.NewInt(100))

	spec := TxBuildSpec{
		ChainID:   big.NewInt(chainID),
		Nonce:     orig.Nonce(),
		To:        self,
		Value:     big.NewInt(0),
		GasLimit:  orig.Gas(),
		GasFeeCap: feeCap,
		GasTipCap: tip,
	}
	tx := BuildDynamicFeeTx(spec)
	signed, err := Sign(tx, key, chainID)
	if err != nil {
		return nil, err
	}
	if err := SendTx(ctx, sender, signed); err != nil {
		return nil, err
	}
	return signed, nil
}
