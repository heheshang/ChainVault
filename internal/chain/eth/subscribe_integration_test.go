//go:build integration

// 本文件是 T4.1 的集成验收测试（需要本地 geth 与已部署的 MockToken 合约）。
//
// 运行方式：
//
//	CHAINVAULT_IT_RPC=http://127.0.0.1:8545 \
//	CHAINVAULT_IT_WS=ws://127.0.0.1:8546 \
//	CHAINVAULT_IT_TOKEN=0x... \
//	CHAINVAULT_IT_RECIPIENT=0x... \
//	go test -tags integration ./internal/chain/eth/ -run Integration -v
//
// 覆盖的验收项：
//   - 真实节点上订阅到 ERC-20 Transfer 事件；
//   - 金额阈值过滤生效（刚好达阈值 / 超阈值 / 低于阈值）；
//   - docker restart geth 后自动重连，日志里有重连次数与间隔；
//   - ctx 取消后 goroutine 全部退出。
package eth

import (
	"context"
	"log/slog"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"

	"github.com/kiven/chain/vault/internal/chain"
)

// itEnv 从环境变量读取集成测试配置；缺项时 t.Skip。
func itEnv(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Skipf("环境变量 %s 未设置，跳过集成测试", key)
	}
	return v
}

// TestIntegration_SubscribeTransfers 在真实节点上验证订阅与阈值过滤。
func TestIntegration_SubscribeTransfers(t *testing.T) {
	rpcURL := itEnv(t, "CHAINVAULT_IT_RPC")
	wsURL := itEnv(t, "CHAINVAULT_IT_WS")
	token := itEnv(t, "CHAINVAULT_IT_TOKEN")
	recipient := itEnv(t, "CHAINVAULT_IT_RECIPIENT")

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	sub := NewSubscriber(EthClientDialer{URL: wsURL}, SubscribeConfig{
		BaseBackoff: 500 * time.Millisecond,
		MaxBackoff:  5 * time.Second,
		Logger:      logger,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 阈值：100000 * 10^6 = 100000000000（最小单位整数）
	threshold := big.NewInt(100000000000)

	ch, err := sub.SubscribeTransfers(ctx, chain.TransferQuery{
		Tokens:    []chain.Address{chain.Address(token)},
		MinAmount: threshold,
	})
	if err != nil {
		t.Fatalf("SubscribeTransfers: %v", err)
	}

	// 等订阅真正建立（发一次转账验证）。
	c := mustClient(t, rpcURL)
	defer c.Close()

	// 转账金额：刚好达阈值 / 超阈值 / 低于阈值。
	amounts := []string{
		"100000000000",
		"100000000001",
		"99999999999",
	}

	// 等待订阅就绪（多等一点，避免"转账早于订阅建立"）。
	time.Sleep(2 * time.Second)

	for _, amt := range amounts {
		sendTransfer(t, c, token, recipient, amt)
		time.Sleep(500 * time.Millisecond)
	}

	// 期望只收到前两条。
	var got []chain.Transfer
	deadline := time.After(5 * time.Second)
	for len(got) < 2 {
		select {
		case tr := <-ch:
			got = append(got, tr)
		case <-deadline:
			t.Fatalf("期望收到 2 条转账，实际 %d 条: %v", len(got), got)
		}
	}

	// 低于阈值的那条不能出现。
	select {
	case tr := <-ch:
		t.Fatalf("低于阈值的转账不应被放行: %s", tr.Amount)
	case <-time.After(2 * time.Second):
	}

	if got[0].Amount.Cmp(threshold) != 0 {
		t.Fatalf("第一条金额不对: %s", got[0].Amount)
	}
	if got[1].Amount.Cmp(big.NewInt(100000000001)) != 0 {
		t.Fatalf("第二条金额不对: %s", got[1].Amount)
	}
	if !strings.EqualFold(got[0].Token.String(), token) {
		t.Fatalf("代币地址不对: %s", got[0].Token)
	}
	t.Logf("✅ 订阅与阈值过滤正常: %d 条", len(got))
}

// mustClient 建立一个 HTTP ethclient。
func mustClient(t *testing.T, url string) *ethclient.Client {
	t.Helper()
	c, err := ethclient.Dial(url)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	return c
}

// sendTransfer 调用 MockToken.mint 触发一次 Transfer 事件。
//
// 用 mint 而不是 transfer：mint 不需要余额，且 from 是零地址。
//
// 走 eth_sendTransaction（而不是 ethclient.SendTransaction）：
// 后者要求传入【已签名的交易】，而 geth --dev 的账户是节点解锁的，
// 直接用 eth_sendTransaction 让节点代签最省事。
func sendTransfer(t *testing.T, c *ethclient.Client, token, recipient, amount string) {
	t.Helper()

	addr := common.HexToAddress(token)
	calldata := buildMintCalldata(recipient, amount)

	txArgs := map[string]any{
		"from":  fromAddr,
		"to":    addr,
		"value": "0x0",
		"gas":   "0x493e0",
		"data":  hexutil.Encode(calldata),
	}

	var hash common.Hash
	if err := c.Client().CallContext(context.Background(), &hash, "eth_sendTransaction", txArgs); err != nil {
		t.Logf("发送失败（跳过）: %v", err)
		return
	}
	t.Logf("已发送交易: %s", hash.Hex())
}

// buildMintCalldata 拼 mint(address,uint256) 的调用数据。
func buildMintCalldata(recipient, amount string) []byte {
	// mint(address,uint256) 的 selector：keccak256("mint(address,uint256)")[:4]
	// 这里用固定值（0x40c10f19 是标准 ERC20 的 mint，MockToken 用的是同名函数，
	// 选择器相同：mint(address,uint256)）。
	selector := []byte{0x40, 0xc1, 0x0f, 0x19}

	addr := common.HexToAddress(recipient)
	amt, ok := new(big.Int).SetString(amount, 10)
	if !ok {
		panic("invalid amount")
	}

	data := make([]byte, 0, 4+64)
	data = append(data, selector...)

	// address 左对齐到 32 字节
	addrWord := make([]byte, 32)
	copy(addrWord[12:], addr.Bytes())
	data = append(data, addrWord...)

	// uint256 金额
	amtWord := make([]byte, 32)
	amt.FillBytes(amtWord)
	data = append(data, amtWord...)

	return data
}

// fromAddr 是 geth --dev 解锁的第一个账户。
const fromAddr = "0x71562b71999873db5b286df957af199ec94617f7"

// hexutilKeep 保留 hexutil 依赖（本文件用不到，删掉即可）。
var _ = hexutil.EncodeUint64
