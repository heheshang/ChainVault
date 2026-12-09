// Package eth 提供基于 go-ethereum 的以太坊链实现。
package eth

import (
	"crypto/ecdsa"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

// TxBuildSpec 描述一笔待构造并签名的 EIP-1559 交易。
//
// 注意：本结构体不持有私钥。私钥只通过 Sign 函数的参数传入，
// 永不落字段，避免 %+v / 日志泄露。
type TxBuildSpec struct {
	ChainID   *big.Int
	Nonce     uint64
	To        *common.Address
	Value     *big.Int
	GasLimit  uint64
	GasFeeCap *big.Int
	GasTipCap *big.Int
	Data      []byte
}

// BuildDynamicFeeTx 构造一笔 type-2 (DynamicFeeTx) 未签名交易。
func BuildDynamicFeeTx(spec TxBuildSpec) *types.Transaction {
	to := spec.To
	if to != nil {
		addr := *to
		to = &addr
	}
	return types.NewTx(&types.DynamicFeeTx{
		ChainID:   spec.ChainID,
		Nonce:     spec.Nonce,
		GasTipCap: spec.GasTipCap,
		GasFeeCap: spec.GasFeeCap,
		Gas:       spec.GasLimit,
		To:        to,
		Value:     spec.Value,
		Data:      spec.Data,
	})
}

// Sign 用给定私钥对交易进行 EIP-155 签名（chainID 绑定在 signer 里）。
// 私钥仅作为参数，不存入任何结构体。
func Sign(tx *types.Transaction, key *ecdsa.PrivateKey, chainID int64) (*types.Transaction, error) {
	if tx == nil {
		return nil, fmt.Errorf("eth: nil transaction")
	}
	if key == nil {
		return nil, fmt.Errorf("eth: nil private key")
	}
	signer := types.LatestSignerForChainID(big.NewInt(chainID))
	signed, err := types.SignTx(tx, signer, key)
	if err != nil {
		return nil, fmt.Errorf("eth: sign tx: %w", err)
	}
	return signed, nil
}

// SenderFromTx 用给定 chainID 的 signer 反解发送方地址。
func SenderFromTx(tx *types.Transaction, chainID int64) (common.Address, error) {
	signer := types.LatestSignerForChainID(big.NewInt(chainID))
	return types.Sender(signer, tx)
}

// AddressFromKey 从私钥派生地址（辅助）。
func AddressFromKey(key *ecdsa.PrivateKey) common.Address {
	return crypto.PubkeyToAddress(key.PublicKey)
}
