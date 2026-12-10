// 本文件是以太坊的 ChainDriver 实现（蓝图 T8.1）。
//
// # 分层
//
//	internal/chain          ChainDriver 接口 + 业务类型（零 SDK 依赖）
//	internal/chain/eth      协议实现细节（JSON-RPC、日志解码、订阅重连）
//	internal/chain/ethereum 本文件：把 eth 的能力拼成 ChainDriver
//
// 这一层只做「适配」：把 TransferFilter 翻译成 chain.TransferQuery，
// 把 eth.Reader / eth.Subscriber 组合起来。它不新增任何链上语义。
//
// # 为什么 GetBlock 用 eth.Reader.BlockByNumber 而不是自己拼 RPC
//
// 区块头的解码（number/hash/parentHash/timestamp 四个字段）已经在
// eth/logs.go 里实现并有测试；这里再写一份就是第二个真相来源。
//
// # SendTx 为什么用 eth_sendRawTransaction
//
// 签名之后的交易是字节串，节点只认这个形式。用 raw 发送还有一个好处：
// 「发送」与「签名」彻底解耦，驱动不需要持有私钥（见 chain.ChainDriver 注释）。
package ethereum

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
)

// Driver 是以太坊的链驱动。
//
// 由 eth.Reader（HTTP 拉取）与 eth.Subscriber（WS 订阅）组成：
// 两个能力可能来自不同的端点（很多节点 HTTP 与 WS 分开暴露）。
type Driver struct {
	// Reader 负责 GetBlock / Health。
	Reader *eth.Reader
	// Subscriber 负责 SubscribeTransfers。
	Subscriber *eth.Subscriber
	// ChainID 是期望的链 ID（广播前由调用方校验，见 eth.VerifyChainID）。
	ChainID int64
}

// Name 实现 chain.ChainDriver。
func (d *Driver) Name() string { return "ethereum" }

// SubscribeTransfers 实现 chain.ChainDriver。
func (d *Driver) SubscribeTransfers(ctx context.Context, f chain.TransferFilter) (<-chan chain.Transfer, error) {
	if d.Subscriber == nil {
		return nil, errors.New("ethereum: subscriber is not configured")
	}
	return d.Subscriber.SubscribeTransfers(ctx, chain.TransferQuery{
		Tokens:     f.Tokens,
		Senders:    f.Senders,
		Recipients: f.Recipients,
		MinAmount:  f.MinAmount,
	})
}

// GetBlock 实现 chain.ChainDriver。
func (d *Driver) GetBlock(ctx context.Context, n uint64) (*chain.Block, error) {
	if d.Reader == nil {
		return nil, errors.New("ethereum: reader is not configured")
	}
	b, err := d.Reader.BlockByNumber(ctx, n)
	if err != nil {
		return nil, err
	}
	return &b, nil
}

// SendTx 实现 chain.ChainDriver：广播已签名交易字节。
func (d *Driver) SendTx(ctx context.Context, raw []byte) (chain.TxHash, error) {
	if d.Reader == nil {
		return "", errors.New("ethereum: reader is not configured")
	}
	if len(raw) == 0 {
		return "", errors.New("ethereum: empty signed transaction")
	}
	hash, err := d.Reader.SendRawTransaction(ctx, "0x"+hex.EncodeToString(raw))
	if err != nil {
		return "", err
	}
	return hash, nil
}

// Health 实现 chain.ChainDriver：能取到链头即视为可用。
func (d *Driver) Health(ctx context.Context) error {
	if d.Reader == nil {
		return errors.New("ethereum: reader is not configured")
	}
	head, err := d.Reader.Head(ctx)
	if err != nil {
		return fmt.Errorf("ethereum: health: %w", err)
	}
	if head == 0 {
		// 高度 0 是合法的（刚启动的 dev 链在创世块），不算错误。
		return nil
	}
	return nil
}

// String 便于日志（不含端点凭据）。
func (d *Driver) String() string {
	return fmt.Sprintf("ethereum(chainID=%d, ws=%v)", d.ChainID, d.Subscriber != nil)
}

// 编译期约束。
var _ chain.ChainDriver = (*Driver)(nil)
