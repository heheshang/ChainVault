package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/metrics"
	"github.com/kiven/chain/vault/internal/risk"
	"github.com/kiven/chain/vault/internal/wallet"
)

// 本文件是 wallet 包窄接口在真实依赖上的适配实现。
//
// 适配层放在 cmd 而不是 wallet 包内，是为了让 wallet 不依赖
// go-ethereum 之外的具体实现（eth.Reader / pgxpool / risk.Gate）；
// 换实现只改这一个文件。

// ============================================================
// 签名
// ============================================================

// hdSigner 是持有助记词的本地签名器（生产应替换为 KMS/HSM）。
type hdSigner struct {
	mnemonic string
	index    uint32
	keys     wallet.MasterKeyProvider
	// addr 是派生地址，签名前用它核对解密出的密钥。
	addr common.Address
}

// Address 实现 wallet.AddressSigner。
func (s *hdSigner) Address(context.Context) (common.Address, error) {
	return wallet.DeriveAddress(s.mnemonic, s.index)
}

// SignTx 实现 wallet.Signer：信封加解密走 Sealer（与 Withdrawer 同一条密钥路径），
// 地址由 evm 的派生函数得到（与 wallet.DeriveAddress 的派生规则一致）。
func (s *hdSigner) SignTx(ctx context.Context, tx *types.Transaction, chainID int64) (*types.Transaction, error) {
	priv, err := wallet.DerivePrivateKey(s.mnemonic, s.index)
	if err != nil {
		return nil, err
	}
	// 用完即零：私钥只在加密与签名的这一小段里以明文存在。
	defer wallet.ZeroKey(priv)

	sealer, err := wallet.NewSealer(s.keys)
	if err != nil {
		return nil, err
	}
	env, err := sealer.EncryptPrivateKey(ctx, crypto.FromECDSA(priv))
	if err != nil {
		return nil, err
	}
	raw, err := sealer.DecryptPrivateKey(ctx, env)
	if err != nil {
		return nil, err
	}
	key, err := crypto.ToECDSA(raw)
	wipeBytes(raw)
	if err != nil {
		return nil, err
	}
	defer wallet.ZeroKey(key)

	// 解密出的密钥必须派生回同一个地址，否则拒绝签名。
	if got := eth.AddressFromKey(key); got != s.addr {
		return nil, fmt.Errorf("%w: derived %s, decrypted %s", wallet.ErrAddressMismatch, s.addr, got)
	}
	slog.DebugContext(ctx, "signing withdrawal", "fingerprint", wallet.PrivateKeyFingerprint(key))
	return types.SignTx(tx, types.LatestSignerForChainID(big.NewInt(chainID)), key)
}

// wipeBytes 清零一段字节。
func wipeBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

// ============================================================
// 广播
// ============================================================

// chainBroadcaster 负责 gas 估计与原始交易广播；nonce 由 NonceManager 管。
type chainBroadcaster struct {
	reader    *eth.Reader
	from      common.Address
	nonce     *wallet.NonceManager
	metrics   *metrics.Metrics
	gasFeeCap uint64
}

// SendTransaction 实现 wallet.Broadcaster：RLP 编码后走 eth_sendRawTransaction。
func (b *chainBroadcaster) SendTransaction(ctx context.Context, tx *types.Transaction) error {
	raw, err := tx.MarshalBinary()
	if err != nil {
		b.metrics.RecordRPC("eth_sendRawTransaction", "encode_error")
		return fmt.Errorf("encode tx: %w", err)
	}
	if _, err := b.reader.SendRawTransaction(ctx, "0x"+hex.EncodeToString(raw)); err != nil {
		b.metrics.RecordRPC("eth_sendRawTransaction", "error")
		return apperr.Wrap(err, "broadcast")
	}
	b.metrics.RecordRPC("eth_sendRawTransaction", "ok")
	return nil
}

// estimateGas 估算一笔转账的 gas，并留 20% 余量。
func (b *chainBroadcaster) estimateGas(ctx context.Context, amount uint64, to common.Address) (uint64, error) {
	call := map[string]any{
		"from":  b.from.Hex(),
		"to":    to.Hex(),
		"value": "0x" + new(big.Int).SetUint64(amount).Text(16),
	}
	raw, err := b.reader.EstimateGas(ctx, call)
	if err != nil {
		return 0, err
	}
	return raw + raw/5, nil
}

// ============================================================
// nonce
// ============================================================

// readerNonce 把 eth.Reader 适配成 wallet.NonceAllocator。
type readerNonce struct{ reader *eth.Reader }

func (r readerNonce) PendingNonce(ctx context.Context, addr string) (uint64, error) {
	return r.reader.PendingNonceAt(ctx, chain.Address(addr))
}

// nonceStore 把本地已用 nonce 存到 Postgres（重启后不回退）。
type nonceStore struct{ pool *pgxpool.Pool }

func (s nonceStore) Load(ctx context.Context, addr string) (uint64, bool, error) {
	var n uint64
	err := s.pool.QueryRow(ctx, `SELECT nonce FROM wallet_nonces WHERE address = $1`, addr).Scan(&n)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return n, true, nil
}

func (s nonceStore) Save(ctx context.Context, addr string, nonce uint64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO wallet_nonces (address, nonce, updated_at)
		VALUES ($1, $2, now())
		ON CONFLICT (address) DO UPDATE SET nonce = EXCLUDED.nonce, updated_at = now()`,
		addr, nonce)
	return err
}

// ============================================================
// 风控
// ============================================================

// riskChecker 把 risk.Gate 适配成 wallet.RiskChecker。
type riskChecker struct {
	gate  *risk.Gate
	state *risk.State
}

func (c riskChecker) Check(ctx context.Context, req *wallet.RiskRequest) (wallet.RiskDecision, error) {
	ctx = risk.WithState(ctx, c.state)
	amount, ok := new(big.Int).SetString(req.Amount, 10)
	if !ok {
		return wallet.RiskDecision{}, fmt.Errorf("bad amount %q", req.Amount)
	}
	d, err := c.gate.Check(ctx, &risk.Request{
		Account: req.Account, To: req.To, Amount: amount,
		Asset: req.Asset, RequestID: req.RequestID,
	})
	if err != nil {
		return wallet.RiskDecision{}, err
	}
	return wallet.RiskDecision{Allow: d.Allow, HitRule: d.HitRule, Reason: d.Reason}, nil
}
