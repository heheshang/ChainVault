package config

import (
	"strings"
	"testing"
)

// validAddress 是 EIP-55 校验和格式的合法地址。
// config.Load() 要求 ADDRESS 必须是校验和形式，
// 因为 common.Address.Hex() 输出的就是校验和形式，两者必须逐字符相等。
const validAddress = "0x71562b71999873DB5b286dF957af199Ec94617F7"

// setValidEnv 设置一组完整合法的环境变量。
// 用 t.Setenv 而不是依赖本地 .env 文件，
// 这样测试在 CI（无 .env）环境同样能跑，且用例之间互不污染。
func setValidEnv(t *testing.T) {
	t.Helper()
	t.Setenv("RPC_URL", "http://127.0.0.1:8545")
	t.Setenv("CHAIN_ID", "1337")
	t.Setenv("DATABASE_URL", "postgres://app:pass@127.0.0.1:5433/appdb?sslmode=disable")
	t.Setenv("ADDRESS", validAddress)
}

// TestLoad 覆盖蓝图 T0.2 的四个验收用例：
// 全合法 / 缺 RPC URL / 地址格式错 / 缺 DATABASE_URL。
func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(t *testing.T)
		wantErr string
	}{
		{
			name:   "全部合法",
			mutate: func(t *testing.T) {},
		},
		{
			name: "缺 RPC URL",
			mutate: func(t *testing.T) {
				t.Setenv("RPC_URL", "")
			},
			wantErr: "RPC_URL",
		},
		{
			name: "缺 CHAIN_ID",
			mutate: func(t *testing.T) {
				t.Setenv("CHAIN_ID", "")
			},
			wantErr: "CHAIN_ID",
		},
		{
			name: "缺 DATABASE_URL",
			mutate: func(t *testing.T) {
				t.Setenv("DATABASE_URL", "")
			},
			wantErr: "DATABASE_URL",
		},
		{
			name: "地址不是 hex",
			mutate: func(t *testing.T) {
				t.Setenv("ADDRESS", "0xZZ562b71999873db5b286df957af199ec94617f7")
			},
			wantErr: "ADDRESS",
		},
		{
			name: "地址长度不对",
			mutate: func(t *testing.T) {
				t.Setenv("ADDRESS", "0x71562b71999873db5b286df957af199ec94617f")
			},
			wantErr: "ADDRESS",
		},
		{
			name: "地址校验和被篡改",
			mutate: func(t *testing.T) {
				// 把校验和里的某个字母改成小写, 地址字节本身没变。
				// config.Load() 要求逐字符等于 common.Address.Hex(),
				// 因此篡改大小写必须被拒。
				t.Setenv("ADDRESS", "0x71562b71999873DB5b286dF957af199Ec94617f7")
			},
			wantErr: "ADDRESS",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setValidEnv(t)
			tt.mutate(t)

			cfg, err := Load()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("期望报错(%s), 实际 err = nil, cfg = %+v", tt.wantErr, cfg)
				}
				// 错误信息必须指出缺的是哪一项, 而不是笼统的 "invalid config"。
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("错误信息未指出 %s: %v", tt.wantErr, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg == nil {
				t.Fatal("config is nil")
			}
			if cfg.RPCURL != "http://127.0.0.1:8545" {
				t.Errorf("RPCURL = %q", cfg.RPCURL)
			}
			if cfg.ChainID != "1337" {
				t.Errorf("ChainID = %q", cfg.ChainID)
			}
			if cfg.DatabaseURL == "" {
				t.Error("DatabaseURL is empty")
			}
			if cfg.Address.Hex() != validAddress {
				t.Errorf("Address = %q, want %q", cfg.Address.Hex(), validAddress)
			}
		})
	}
}

// TestNewConfig 确认 NewConfig 把环境变量原样搬进结构体。
func TestNewConfig(t *testing.T) {
	setValidEnv(t)

	cfg := NewConfig()
	if cfg == nil {
		t.Fatal("config is nil")
	}
	if cfg.RPCURL != "http://127.0.0.1:8545" {
		t.Errorf("RPCURL = %q", cfg.RPCURL)
	}
	if cfg.ChainID != "1337" {
		t.Errorf("ChainID = %q", cfg.ChainID)
	}
	if cfg.DatabaseURL == "" {
		t.Error("DatabaseURL is empty")
	}
	if cfg.Address.Hex() != validAddress {
		t.Errorf("Address = %q, want %q", cfg.Address.Hex(), validAddress)
	}
}
