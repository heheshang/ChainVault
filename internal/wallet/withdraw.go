// 本文件把 P7 的三块拼成一条完整的出金链路（蓝图 P7 通关标准）：
//
//	派生地址 → 加密存私钥 → 风控判定 → 签名 → 广播
//
// # 每一步的失败语义
//
//	派生    失败 = 助记词/路径错 → 拒绝，不产生任何密钥
//	加密    失败 = 主密钥不可用 → 拒绝（fail closed）
//	风控    拒绝 = 拦截，留痕，不签名（上链后没有刹车）
//	签名    失败 = 私钥与期望地址不符 / 链 ID 错 → 拒绝
//	广播    失败 = 进池失败（可重试的按 apperr 语义处理）
//
// # 为什么风控在签名之前
//
// 签名会消耗密钥材料、产生可广播的密文；被风控拦下的请求不应该走这么远。
// 顺序是：所有「能拒绝」的检查都在「会产生副作用」的动作之前。
//
// # 可拆分性
//
// Signer / Broadcaster / RiskChecker 都是本包定义的窄接口。
// 生产上 Signer 换成 KMS/HSM 实现、RiskChecker 换成 internal/risk.Gate，
// Withdrawer 一行不改。
package wallet

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

// Signer 是签名能力。生产实现可以是本地私钥、KMS 或 HSM。
type Signer interface {
	// SignTx 对交易签名（返回新交易，不修改入参）。
	SignTx(ctx context.Context, tx *types.Transaction, chainID int64) (*types.Transaction, error)
}

// AddressSigner 是可自报地址的 Signer。
//
// KMS / HSM 都能回答「我这把密钥对应哪个地址」；签名前必须核对它，
// 否则密钥库配错（拿 A 的密钥签 B 的请求）会静默签出一笔
// 从错误地址发出的交易。
type AddressSigner interface {
	Signer
	Address(ctx context.Context) (common.Address, error)
}

// Broadcaster 是广播能力。
//
// 返回 nil 只代表「进池成功」，不代表上链（T5.2）。
type Broadcaster interface {
	SendTransaction(ctx context.Context, tx *types.Transaction) error
}

// WithdrawRequest 是一次出金请求。
type WithdrawRequest struct {
	// Index 是 HD 地址下标。
	Index uint32
	// To 是收款地址。
	To common.Address
	// Amount 是最小单位金额。
	Amount uint64
	// Nonce / GasLimit / GasFeeCap / GasTipCap 由调用方（链上状态）给出。
	Nonce     uint64
	GasLimit  uint64
	GasFeeCap uint64
	GasTipCap uint64
	// RequestID 用于风控留痕。
	RequestID string
}

// WithdrawResult 是一条出金链路的结果。
type WithdrawResult struct {
	From    common.Address
	Tx      *types.Transaction
	TxHash  common.Hash
	KeyID   string // 信封用的主密钥版本
	RiskHit string // 风控命中的规则（放行时为空或 allow_list）
}

// ErrRiskRejected 表示风控拦截。
var ErrRiskRejected = errors.New("wallet: withdraw rejected by risk gate")

// ErrAddressMismatch 表示解密出的私钥与派生地址不一致
// （信封存错了密钥 / keyID 指错 / 助记词变了）。
var ErrAddressMismatch = errors.New("wallet: decrypted key does not match derived address")

// RiskRequest 是给风控的请求。
//
// 用独立类型而不是直接依赖 internal/risk：wallet 是签名侧，
// 不应该把风控的配置结构拖进来；适配在装配层（cmd / 集成测试）做。
type RiskRequest struct {
	Account   string
	To        string
	Amount    string
	Asset     string
	RequestID string
}

// RiskDecision 是风控结论。
type RiskDecision struct {
	Allow   bool
	HitRule string
	Reason  string
}

// RiskChecker 是风控闸门的最小能力。
type RiskChecker interface {
	Check(ctx context.Context, req *RiskRequest) (RiskDecision, error)
}

// Withdrawer 串联整条链路。
type Withdrawer struct {
	// Mastern 是助记词来源（只在内存里）。
	Mastern string
	// Sealer 加密私钥。
	Sealer *Sealer
	// Signer 签名。
	Signer Signer
	// Broadcaster 广播。
	Broadcaster Broadcaster
	// Risk 风控闸门（nil = 不启用，仅测试用）。
	Risk RiskChecker
	// ChainID 目标链。
	ChainID int64
}

// Execute 执行一条出金请求。
func (w *Withdrawer) Execute(ctx context.Context, req WithdrawRequest) (WithdrawResult, error) {
	if w.Sealer == nil || w.Signer == nil || w.Broadcaster == nil {
		return WithdrawResult{}, errors.New("wallet: withdrawer is missing sealer/signer/broadcaster")
	}
	res := WithdrawResult{}

	// 1. 派生地址（助记词只在这一步使用）。
	addr, err := DeriveAddress(w.Mastern, req.Index)
	if err != nil {
		return res, fmt.Errorf("derive address: %w", err)
	}
	res.From = addr

	// 1.5 签名器持有的密钥必须就是派生出的地址。
	if as, ok := w.Signer.(AddressSigner); ok {
		signerAddr, err := as.Address(ctx)
		if err != nil {
			return res, fmt.Errorf("signer address: %w", err)
		}
		if signerAddr != addr {
			return res, fmt.Errorf("%w: derived %s, signer holds %s", ErrAddressMismatch, addr, signerAddr)
		}
	}

	// 2. 取私钥并加密存储（模拟密钥库里长期保存的形态）。
	priv, err := derivePrivateKey(w.Mastern, req.Index)
	if err != nil {
		return res, fmt.Errorf("derive private key: %w", err)
	}
	raw := crypto.FromECDSA(priv)
	zeroECDSAKey(priv)
	env, err := w.Sealer.EncryptPrivateKey(ctx, raw)
	wipe(raw)
	if err != nil {
		return res, fmt.Errorf("seal private key: %w", err)
	}
	res.KeyID = env.KeyID

	// 3. 风控（广播之前、签名之前）。
	if w.Risk != nil {
		d, err := w.Risk.Check(ctx, &RiskRequest{
			Account:   addr.Hex(),
			To:        req.To.Hex(),
			Amount:    new(big.Int).SetUint64(req.Amount).String(),
			Asset:     "ETH",
			RequestID: req.RequestID,
		})
		if err != nil {
			return res, fmt.Errorf("risk check: %w", err)
		}
		if !d.Allow {
			return res, fmt.Errorf("%w: rule=%s reason=%s", ErrRiskRejected, d.HitRule, d.Reason)
		}
		res.RiskHit = d.HitRule
	}

	// 4. 解密私钥（模拟从密钥库取出）。
	raw, err = w.Sealer.DecryptPrivateKey(ctx, env)
	if err != nil {
		return res, fmt.Errorf("unseal private key: %w", err)
	}
	key, err := privateKeyFromBytes(raw)
	wipe(raw)
	if err != nil {
		return res, err
	}
	defer zeroECDSAKey(key)

	// 4.5 解密出的密钥必须派生回同一个地址，否则拒绝签名。
	if got := AddressFromPrivateKey(key); got != addr {
		return res, fmt.Errorf("%w: derived %s, decrypted %s", ErrAddressMismatch, addr, got)
	}

	// 5. 构造并签名。
	to := req.To
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   new(big.Int).SetInt64(w.ChainID),
		Nonce:     req.Nonce,
		GasTipCap: new(big.Int).SetUint64(req.GasTipCap),
		GasFeeCap: new(big.Int).SetUint64(req.GasFeeCap),
		Gas:       req.GasLimit,
		To:        &to,
		Value:     new(big.Int).SetUint64(req.Amount),
	})
	signed, err := w.Signer.SignTx(ctx, tx, w.ChainID)
	if err != nil {
		return res, fmt.Errorf("sign: %w", err)
	}
	res.Tx = signed
	res.TxHash = signed.Hash()

	// 6. 广播。
	if err := w.Broadcaster.SendTransaction(ctx, signed); err != nil {
		return res, fmt.Errorf("broadcast %s: %w", res.TxHash.Hex(), err)
	}
	return res, nil
}

// privateKeyFromBytes 把 32 字节转成 *ecdsa.PrivateKey。
func privateKeyFromBytes(b []byte) (*ecdsa.PrivateKey, error) {
	if len(b) != 32 {
		return nil, fmt.Errorf("wallet: private key must be 32 bytes, got %d", len(b))
	}
	return crypto.ToECDSA(b)
}
