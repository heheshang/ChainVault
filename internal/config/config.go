package config

import (
	"errors"
	"log"
	"os"
	"path/filepath"

	"github.com/ethereum/go-ethereum/common"
	"github.com/joho/godotenv"
)

type Config struct {
	RPCURL      string
	ChainID     string
	DatabaseURL string
	Address     common.Address
}

func Load() (*Config, error) {
	loadDotEnv()
	//启动即校验：RPC URL 非空、chainID 与 URL 不矛盾、阈值 > 0、监听地址格式合法（common.IsHexAddress + EIP-55 校验）
	if os.Getenv("RPC_URL") == "" {
		return nil, errors.New("RPC_URL is not set")
	}
	if os.Getenv("CHAIN_ID") == "" {
		return nil, errors.New("CHAIN_ID is not set")
	}
	if os.Getenv("DATABASE_URL") == "" {
		return nil, errors.New("DATABASE_URL is not set")
	}
	//监听地址格式合法（common.IsHexAddress + EIP-55 校验）
	if !common.IsHexAddress(os.Getenv("ADDRESS")) {
		return nil, errors.New("ADDRESS is not a valid address")
	}
	addrStr := os.Getenv("ADDRESS")
	if common.HexToAddress(addrStr).Hex() != addrStr {
		return nil, errors.New("ADDRESS is not a valid address")
	}

	return NewConfig(), nil
}

// loadDotEnv 从当前工作目录向上查找 .env 并加载。
// 这样无论从仓库根目录运行 `go run ./cmd/xxx`，还是在包目录内执行
// `go test ./...`，都能找到仓库根目录的 .env。
// .env 中已存在的系统环境变量不会被覆盖。
func loadDotEnv() {
	dir, err := os.Getwd()
	if err != nil {
		log.Println("无法获取工作目录，将使用系统环境变量")
		return
	}
	for {
		path := filepath.Join(dir, ".env")
		if _, err := os.Stat(path); err == nil {
			if err := godotenv.Load(path); err != nil {
				log.Printf("加载 %s 失败，将使用系统环境变量: %v", path, err)
			}
			return
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	log.Println("未找到 .env 文件，将使用系统环境变量")
}

func NewConfig() *Config {
	return &Config{
		RPCURL:      os.Getenv("RPC_URL"),
		ChainID:     os.Getenv("CHAIN_ID"),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		Address:     common.HexToAddress(os.Getenv("ADDRESS")),
	}
}
