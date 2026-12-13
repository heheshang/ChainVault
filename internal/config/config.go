// Package config 把环境变量翻译成各进程的强类型配置。
//
// # 分层
//
//	config             环境变量 → 结构体（env.go 提供取值原语，process.go 提供进程配置）
//	领域包（indexer/monitor/alert/risk） 自己的算法默认值
//
// 这样默认值只有一个出处：谁定义语义，谁定义默认值。cmd 层因此只剩装配。
//
// # .env 的作用范围
//
// 只用于本地开发：从当前工作目录向上找 .env 并加载，已存在的系统环境变量
// 不会被覆盖。生产环境由编排注入环境变量，不会命中这个文件。
package config

import (
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/joho/godotenv"
)

var loadEnvOnce sync.Once

func loadDotEnv() {
	loadEnvOnce.Do(loadDotEnvFile)
}

// ReloadDotEnv 重新读取 .env 并覆盖进程环境里的同名变量。
//
// 只覆盖 .env 中出现的键：系统环境注入的值（生产编排）不受影响，
// 除非它们也在文件里被显式覆盖。热加载用它拿到最新的文件内容。
func ReloadDotEnv() error {
	dir, err := os.Getwd()
	if err != nil {
		return err
	}
	for {
		path := filepath.Join(dir, ".env")
		if _, err := os.Stat(path); err == nil {
			vals, err := godotenv.Read(path)
			if err != nil {
				return err
			}
			for k, v := range vals {
				if err := os.Setenv(k, v); err != nil {
					return err
				}
			}
			return nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil // 没有 .env：生产由编排注入，无需重载。
		}
		dir = parent
	}
}

func loadDotEnvFile() {
	dir, err := os.Getwd()
	if err != nil {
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
			return
		}
		dir = parent
	}
}
