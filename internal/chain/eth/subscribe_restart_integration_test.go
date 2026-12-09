//go:build integration

// 本文件验证「断线自动重订阅」在真实节点上的行为（docker restart geth）。
//
// 运行方式与 subscribe_integration_test.go 相同，另外需要：
//   - CHAINVAULT_IT_RESTART_CMD：执行重启的命令，例如 "docker restart chainvault-geth"
//
// 验收点：
//   - 重启节点后，客户端自动重连（不需要人工干预）；
//   - 重连期间的事件会丢失（这是订阅的固有语义），
//     但【重连之后】的事件必须能重新收到；
//   - 日志里能看到重连次数与间隔。
package eth

import (
	"context"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethclient"

	"github.com/kiven/chain/vault/internal/chain"
)

// TestIntegration_ResubscribeAfterNodeRestart 验证节点重启后自动重连。
func TestIntegration_ResubscribeAfterNodeRestart(t *testing.T) {
	rpcURL := itEnv(t, "CHAINVAULT_IT_RPC")
	wsURL := itEnv(t, "CHAINVAULT_IT_WS")
	token := itEnv(t, "CHAINVAULT_IT_TOKEN")
	recipient := itEnv(t, "CHAINVAULT_IT_RECIPIENT")
	restartCmd := itEnv(t, "CHAINVAULT_IT_RESTART_CMD")

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	sub := NewSubscriber(EthClientDialer{URL: wsURL}, SubscribeConfig{
		BaseBackoff: 500 * time.Millisecond,
		MaxBackoff:  5 * time.Second,
		Logger:      logger,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := sub.SubscribeTransfers(ctx, chain.TransferQuery{
		Tokens: []chain.Address{chain.Address(token)},
	})
	if err != nil {
		t.Fatalf("SubscribeTransfers: %v", err)
	}

	// 等订阅建立。
	time.Sleep(2 * time.Second)

	c := mustClient(t, rpcURL)
	defer c.Close()

	// 重启前发一笔，确认订阅是通的。
	sendTransfer(t, c, token, recipient, "100000000000")
	select {
	case tr := <-ch:
		t.Logf("重启前收到转账: %s", tr.Amount)
	case <-time.After(10 * time.Second):
		t.Fatal("重启前未收到转账")
	}

	// 重启节点。
	t.Logf("执行: %s", restartCmd)
	out, err := exec.Command("sh", "-c", restartCmd).CombinedOutput()
	t.Logf("重启输出: %s", out)
	if err != nil {
		t.Fatalf("重启命令失败: %v", err)
	}

	// 等节点恢复（geth --dev 起来大约几秒）。
	t.Log("等待节点恢复...")

	// 客户端应当自动重连。轮询 reconnect 计数。
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if sub.ReconnectCount() > 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if sub.ReconnectCount() == 0 {
		t.Fatal("节点重启后未发生重连")
	}
	t.Logf("✅ 检测到重连，次数=%d 间隔=%s", sub.ReconnectCount(), sub.LastRetryDelay())

	// 等节点完全可用。
	if err := waitRPCReady(rpcURL, 90*time.Second); err != nil {
		t.Fatalf("节点未恢复: %v", err)
	}
	t.Log("节点已恢复")

	// 等客户端真正重连上（可能需要几轮退避）。
	for time.Now().Before(deadline) {
		c2, err := ethclientDial(rpcURL)
		if err == nil {
			c2.Close()
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// 重连后再发一笔，必须能收到。
	time.Sleep(3 * time.Second)
	c3 := mustClient(t, rpcURL)
	defer c3.Close()
	sendTransfer(t, c3, token, recipient, "100000000001")

	deadline2 := time.After(60 * time.Second)
	for {
		select {
		case tr := <-ch:
			if tr.Amount.Cmp(big.NewInt(100000000001)) == 0 {
				t.Logf("✅ 重连后收到转账: %s", tr.Amount)
				t.Logf("✅ 总重连次数=%d 最近间隔=%s", sub.ReconnectCount(), sub.LastRetryDelay())
				return
			}
			t.Logf("收到其它转账（重启期间的重放）: %s", tr.Amount)
		case <-deadline2:
			t.Fatalf("重连后未收到转账（重连次数=%d）", sub.ReconnectCount())
		}
	}
}

// waitRPCReady 等节点 RPC 可用。
func waitRPCReady(rpcURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := ethclientDial(rpcURL)
		if err == nil {
			c.Close()
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return errors.New("timeout waiting for rpc")
}

// ethclientDial 建立一个 HTTP ethclient。
func ethclientDial(url string) (*ethclient.Client, error) {
	return ethclient.Dial(url)
}
