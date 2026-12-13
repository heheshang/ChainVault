package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// 环境变量读取的统一入口。
//
// 三个进程（indexer / walletd / monitor）此前各自复制了一份 envInt /
// envDuration / envString：同一个「读整数，读不出来就用默认值」的语义
// 被写了三遍，而且三份对「空字符串」「0」的处理并不完全一致。
// 这里只保留一份，行为写进 doc 注释 —— 配置解析是启动期最容易出
// 静默错误的地方，行为必须唯一。

// EnvString 读字符串；去空白后为空则返回 def。
func EnvString(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// EnvInt 读整数；缺失或不可解析时返回 def（不报错：可选调参项）。
func EnvInt(key string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key))); err == nil {
		return n
	}
	return def
}

// EnvInt32 读 int32（连接池大小等）。
func EnvInt32(key string, def int32) int32 {
	return int32(EnvInt(key, int(def)))
}

// EnvUint64 读无符号整数；缺失或不可解析时返回 def。
func EnvUint64(key string, def uint64) uint64 {
	if n, err := strconv.ParseUint(strings.TrimSpace(os.Getenv(key)), 10, 64); err == nil {
		return n
	}
	return def
}

// Uint8 把已验证在 0-255 内的整数收窄成 uint8。
// 调用方先完成范围校验（例如解析 "name:token:min:decimals" 的第四段）。
func Uint8(n uint64) uint8 { return uint8(n) }

// EnvDuration 读时长（"5s" / "1m"）；非正值视为未设置，返回 def。
func EnvDuration(key string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(strings.TrimSpace(os.Getenv(key))); err == nil && d > 0 {
		return d
	}
	return def
}

// EnvList 读逗号分隔列表；自动去空白、丢弃空项。
func EnvList(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// RequireEnv 读必填字符串；缺失时返回带变量名的错误。
//
// 必填项的意义：空值往往能「成功」启动一个错误的进程
// （空助记词会安静地派生出另一个钱包），所以宁可拒绝启动。
func RequireEnv(key, hint string) (string, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		if hint != "" {
			return "", &MissingEnvError{Key: key, Hint: hint}
		}
		return "", &MissingEnvError{Key: key}
	}
	return v, nil
}

// RequirePositiveInt64 读必填正整数（chainID 这类「0 也是错」的项）。
func RequirePositiveInt64(key string) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return 0, &MissingEnvError{Key: key}
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return 0, &InvalidEnvError{Key: key, Value: v, Want: "positive integer"}
	}
	return n, nil
}

// MissingEnvError 表示必填环境变量缺失。
type MissingEnvError struct {
	Key  string
	Hint string
}

func (e *MissingEnvError) Error() string {
	if e.Hint != "" {
		return e.Key + " is not set (" + e.Hint + ")"
	}
	return e.Key + " is not set"
}

// InvalidEnvError 表示环境变量存在但格式不合法。
type InvalidEnvError struct {
	Key   string
	Value string
	Want  string
}

func (e *InvalidEnvError) Error() string {
	return e.Key + " " + strconv.Quote(e.Value) + " must be a " + e.Want
}
