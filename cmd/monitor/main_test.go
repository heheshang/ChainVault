// 本文件测 monitor 装配层的纯函数部分：阈值换算、金额格式化。
//
// 这里刻意不测「订阅 → 状态机」的串联：那需要数据库与节点，
// 属于集成测试的范畴；而各段的语义在 internal/monitor 与 internal/alert
// 里已有独立的验收测试。在装配层重复测一遍只会得到两份会各自漂移的断言。
package main

import (
	"math/big"
	"testing"

	"github.com/kiven/chain/vault/internal/config"
)

// TestBuildTargetsConvertsDecimals 是防「忘除精度」的回归测试。
//
// 配置里写的是人类可读数量（100000 USDT），而链上金额是最小单位；
// 漏掉 decimals 会让阈值小 10^6 倍，表现为「0.1 个 USDT 就告警」。
func TestBuildTargetsConvertsDecimals(t *testing.T) {
	specs := []config.MonitorTarget{
		{Name: "usdt", Token: "0x1111111111111111111111111111111111111111", MinTokens: "100000", Decimals: 6},
		{Name: "weth", Token: "0x2222222222222222222222222222222222222222", MinTokens: "1", Decimals: 18},
	}
	targets, err := buildTargets(specs)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 {
		t.Fatalf("targets = %d, want 2", len(targets))
	}

	wantUSDT, _ := new(big.Int).SetString("100000000000", 10) // 100000 * 10^6
	if targets[0].MinAmount.Cmp(wantUSDT) != 0 {
		t.Fatalf("usdt threshold = %s, want %s", targets[0].MinAmount, wantUSDT)
	}
	wantWETH := new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
	if targets[1].MinAmount.Cmp(wantWETH) != 0 {
		t.Fatalf("weth threshold = %s, want %s", targets[1].MinAmount, wantWETH)
	}
	if targets[0].Name != "usdt" {
		t.Fatalf("name = %q", targets[0].Name)
	}
}

// TestBuildTargetsRejectsBadSpec 覆盖配置错误：非法数量必须在启动期被拒。
func TestBuildTargetsRejectsBadSpec(t *testing.T) {
	specs := []config.MonitorTarget{{Name: "bad", MinTokens: "12a", Decimals: 6}}
	if _, err := buildTargets(specs); err == nil {
		t.Fatal("want error for non-numeric min_tokens")
	}
}

// TestAmountStringNilSafe 保护告警正文不出现 "<nil>"。
func TestAmountStringNilSafe(t *testing.T) {
	if got := amountString(nil); got != "0" {
		t.Fatalf("amountString(nil) = %q, want 0", got)
	}
	if got := amountString(big.NewInt(42)); got != "42" {
		t.Fatalf("amountString(42) = %q", got)
	}
}
