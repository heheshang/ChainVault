package config

import (
	"strings"
	"testing"
	"time"
)

// 本文件测配置解析的语义边界。
//
// 配置是启动期最容易出静默错误的地方：「读不出来就用默认值」与
// 「读不出来就报错」必须逐项定死，否则一个拼错的环境变量会让
// 进程带着默认值跑一整天，而日志里看不出任何异常。

func TestRequireEnv(t *testing.T) {
	t.Setenv("CV_TEST_REQUIRED", "")
	if _, err := RequireEnv("CV_TEST_REQUIRED", "set it"); err == nil {
		t.Fatal("want error for missing env")
	} else if got := err.Error(); !strings.Contains(got, "CV_TEST_REQUIRED") || !strings.Contains(got, "set it") {
		t.Fatalf("error must name the key and hint: %q", got)
	}

	t.Setenv("CV_TEST_REQUIRED", "  value  ")
	v, err := RequireEnv("CV_TEST_REQUIRED", "")
	if err != nil || v != "value" {
		t.Fatalf("v = %q, err = %v", v, err)
	}
}

func TestEnvPrimitives(t *testing.T) {
	t.Setenv("CV_INT", "42")
	t.Setenv("CV_BAD_INT", "4x")
	t.Setenv("CV_DUR", "5s")
	t.Setenv("CV_ZERO_DUR", "0s")
	t.Setenv("CV_LIST", " a , ,b ")

	if got := EnvInt("CV_INT", 1); got != 42 {
		t.Fatalf("EnvInt = %d", got)
	}
	if got := EnvInt("CV_BAD_INT", 7); got != 7 {
		t.Fatalf("EnvInt bad = %d, want fallback 7", got)
	}
	if got := EnvDuration("CV_DUR", time.Second); got != 5*time.Second {
		t.Fatalf("EnvDuration = %v", got)
	}
	// 非正时长视为未设置：0 秒的「等待」在任何语义下都是错配。
	if got := EnvDuration("CV_ZERO_DUR", time.Minute); got != time.Minute {
		t.Fatalf("EnvDuration zero = %v, want fallback", got)
	}
	if got := EnvList("CV_LIST"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("EnvList = %v", got)
	}
}

func TestRequirePositiveInt64(t *testing.T) {
	t.Setenv("CV_CHAIN", "1337")
	if v, err := RequirePositiveInt64("CV_CHAIN"); err != nil || v != 1337 {
		t.Fatalf("v = %d, err = %v", v, err)
	}
	t.Setenv("CV_CHAIN", "0")
	if _, err := RequirePositiveInt64("CV_CHAIN"); err == nil {
		t.Fatal("chain id 0 must be rejected")
	}
}

// TestParseMonitorTarget 覆盖 MONITOR_TARGETS 的解析（配置里最容易写错的一项）。
func TestParseMonitorTarget(t *testing.T) {
	got, err := ParseMonitorTarget("usdt:0xABCDEF0000000000000000000000000000000001:100000:6")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "usdt" || got.Decimals != 6 || got.MinTokens != "100000" {
		t.Fatalf("target = %+v", got)
	}
	// 地址必须被归一化成小写（否则同一个合约会有两种写法）。
	if got.Token.String() != "0xabcdef0000000000000000000000000000000001" {
		t.Fatalf("token = %s", got.Token)
	}

	for _, bad := range []string{"usdt:0x01:100", "usdt:0x01:100:6:extra", "usdt:0x01:abc:6", "usdt:0x01:100:x"} {
		if _, err := ParseMonitorTarget(bad); err == nil {
			t.Fatalf("want error for %q", bad)
		}
	}
}
