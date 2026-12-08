// Command addr 把十六进制地址转换成 EIP-55 校验和格式。
//
// 用途: geth dev 模式返回的账户地址是全小写的, 而 internal/config.Load()
// 要求 ADDRESS 必须是 EIP-55 校验和格式(大小写混排), 否则启动即报错。
// 这个小工具负责在两者之间做转换, 避免在 Makefile 里用 shell 硬拼大小写。
//
// 用法:
//
//	go run ./tools/addr -addr 0x71562b71999873db5b286df957af199ec94617f7
//
// 输出 EIP-55 校验和地址; 传入非法地址时退出码为 1。
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/kiven/chain/vault/internal/evm"
)

func main() {
	addr := flag.String("addr", "", "十六进制地址, 例如 0x71562b...17f7")
	flag.Parse()

	if *addr == "" {
		fmt.Fprintln(os.Stderr, "用法: go run ./tools/addr -addr <0x...>")
		os.Exit(2)
	}

	checksum, ok := evm.ChecksumEIP55(*addr)
	if !ok {
		fmt.Fprintf(os.Stderr, "❌ 不是合法地址: %s\n", *addr)
		os.Exit(1)
	}

	fmt.Println(checksum)
}
