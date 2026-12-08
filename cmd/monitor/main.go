package main

import (
	"context"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/logx"
)

// weiPerEther 是 1 ETH 对应的 wei 数量（10^18）。
var weiPerEther = new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)

// formatEther 把 wei 精确转换为 ETH 字符串，保留 18 位小数并去掉末尾多余的 0。
// 使用 big.Rat 做整数除法，避免 big.Float 在超大余额（如 geth --dev 的 2^256-9）
// 或极小余额上损失精度、或输出科学计数法。
func formatEther(wei *big.Int) string {
	s := new(big.Rat).SetFrac(wei, weiPerEther).FloatString(18)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimSuffix(s, ".")
	}
	return s
}

func main() {
	logger := logx.New()

	// main 入口生成 traceID 并写入 context
	ctx := logx.WithTraceID(context.Background(), "trace-abc-123")
	logger = logx.WithTrace(ctx, logger)
	logger.Info("Starting monitor...")
	cfg, err := config.Load()
	if err != nil {
		logger.Error("Failed to load config", "error", err.Error())
		return
	}
	// geth 提供的是 JSON-RPC，不是 net/rpc，使用 ethclient 连接。
	client, err := ethclient.Dial(cfg.RPCURL)

	if err != nil {
		logger.Error("Failed to connect to Ethereum client", "error", err.Error())
		return
	}
	defer client.Close()

	balance, err := client.BalanceAt(context.Background(), cfg.Address, nil)
	if err != nil {
		logger.Error("Failed to get balance", "error", err.Error())
		return
	}
	logger.Info("Balance", "address", cfg.Address.Hex(), "balance", balance, "Eth", formatEther(balance))
}
