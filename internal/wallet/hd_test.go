package wallet

import (
	"os/exec"
	"strings"
	"testing"
)

// 对照向量由 cast 1.10.0 生成（foundry 的 cast，与 go-ethereum 的密钥库同源）。
//
// 生成命令：
//
//	cast wallet address --mnemonic "$M" --mnemonic-index 0
//	cast wallet private-key "$M" 0
//
// 不要把这里的助记词当钱包用：
//
// test-only, never fund
//
// 它们都是公开的测试助记词（其中 hardhat 那条是全网皆知的 dev 账户），
// 对应地址在任何公链上都不要转钱进去。
const (
	// hardhatMnemonic 是 Hardhat / Anvil 默认开发账户的助记词。
	hardhatMnemonic = "test test test test test test test test test test test junk" // test-only, never fund
	// abandonMnemonic 是 BIP39 规范的示例助记词。
	abandonMnemonic = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about" // test-only, never fund
)

type vector struct {
	mnemonic string
	index    uint32
	address  string // EIP-55
	private  string // 不带 0x 的小写 hex
}

var deriveVectors = []vector{
	{hardhatMnemonic, 0, "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266", "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"},
	{hardhatMnemonic, 1, "0x70997970C51812dc3A010C7d01b50e0d17dc79C8", "59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"},
	{hardhatMnemonic, 2, "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC", "5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a"},
	{abandonMnemonic, 0, "0x9858EfFD232B4033E47d90003D41EC34EcaEda94", "1ab42cc412b618bdea3a599e3c9bae199ebf030895b039e9db1e30dafb12b727"},
	{abandonMnemonic, 1, "0x6Fac4D18c912343BF86fa7049364Dd4E424Ab9C0", "9a983cb3d832fbde5ab49d692b7a8bf5b5d232479c99333d0fc8e1d21f1b55b6"},
	{abandonMnemonic, 2, "0xb6716976A3ebe8D39aCEB04372f22Ff8e6802D7A", "5b824bd1104617939cd07c117ddc4301eb5beeca0904f964158963d69ab9d831"},
}

// TestDeriveAddressMatchesCast 是 T7.1 的核心验收：前 3 个地址与外部工具逐字符一致。
func TestDeriveAddressMatchesCast(t *testing.T) {
	for _, v := range deriveVectors {
		addr, err := DeriveAddress(v.mnemonic, v.index)
		if err != nil {
			t.Fatalf("DeriveAddress(index=%d) error = %v", v.index, err)
		}
		if got := ChecksumHex(addr); got != v.address {
			t.Fatalf("index %d address mismatch\n got: %s\nwant: %s", v.index, got, v.address)
		}
	}
}

// TestDerivePrivateKeyMatchesCast 顺带核对私钥：地址一致也可能是巧合，
// 私钥一致才能证明整条 BIP32 链路（含 hardened 段）都对。
func TestDerivePrivateKeyMatchesCast(t *testing.T) {
	for _, v := range deriveVectors {
		if v.private == "" {
			continue
		}
		p, err := AddressPath(v.index)
		if err != nil {
			t.Fatalf("AddressPath(%d): %v", v.index, err)
		}
		m, err := MasterFromMnemonic(v.mnemonic)
		if err != nil {
			t.Fatalf("master: %v", err)
		}
		priv, err := m.Derive(p)
		m.Zero()
		if err != nil {
			t.Fatalf("derive: %v", err)
		}
		got := strings.TrimPrefix(ChecksumHex(AddressFromPrivateKey(priv)), "0x")
		_ = got
		//nolint:staticcheck // SA1019: 测试只需读出私钥数值做对照
		raw := priv.D.Text(16)
		if len(raw) < 64 {
			raw = strings.Repeat("0", 64-len(raw)) + raw
		}
		if raw != v.private {
			t.Fatalf("index %d private key mismatch\n got: %s\nwant: %s", v.index, raw, v.private)
		}
	}
}

// TestDeriveAddressDeterministic 保证同一输入永远得到同一结果。
func TestDeriveAddressDeterministic(t *testing.T) {
	a1, err := DeriveAddress(hardhatMnemonic, 0)
	if err != nil {
		t.Fatal(err)
	}
	a2, err := DeriveAddress(hardhatMnemonic, 0)
	if err != nil {
		t.Fatal(err)
	}
	if a1 != a2 {
		t.Fatalf("non-deterministic: %s != %s", a1, a2)
	}
}

// TestDeriveAddressRejectsInvalidMnemonic 覆盖校验和/词表的拒绝。
func TestDeriveAddressRejectsInvalidMnemonic(t *testing.T) {
	cases := map[string]string{
		"empty":     "",
		"11 words":  "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon",
		"bad word":  "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon zzzz",
		"bad check": "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon",
	}
	for name, mn := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DeriveAddress(mn, 0); err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}
}

// TestAddressIndexLimit 是「i 上限可配」的边界：上限本身必须被拒绝。
func TestAddressIndexLimit(t *testing.T) {
	if AddressIndexLimit != 1<<31 {
		t.Fatalf("AddressIndexLimit = %d, want 2^31", AddressIndexLimit)
	}
	if _, err := AddressPath(AddressIndexLimit - 1); err != nil {
		t.Fatalf("index limit-1 should be valid: %v", err)
	}
	if _, err := AddressPath(AddressIndexLimit); err == nil {
		t.Fatal("index == limit should be rejected")
	}
}

// TestParsePath 覆盖路径解析的接受与拒绝。
func TestParsePath(t *testing.T) {
	ok := []string{
		"m/44'/60'/0'/0/0",
		"m/44h/60h/0h/0/1",
		"m/0",
		"m",
	}
	for _, s := range ok {
		if _, err := ParsePath(s); err != nil {
			t.Fatalf("ParsePath(%q) = %v, want ok", s, err)
		}
	}
	bad := []string{
		"",
		"44'/60'/0'/0/0",   // 缺 m
		"m//0",             // 空段
		"m/44'/60'/0'/0/x", // 非数字
		"m/44'/60'/0'/0/",  // 尾随斜杠
		"m/4294967296",     // 溢出
		"m/2147483648",     // 落在 hardened 区却没带标记
		"m/2147483648'",    // hardened 区带标记也越界
	}
	for _, s := range bad {
		if _, err := ParsePath(s); err == nil {
			t.Fatalf("ParsePath(%q) = nil error, want error", s)
		}
	}
}

// TestWrongPathRejected 是 T7.1 验收的第二条：
// 路径写错（少一级、漏 hardened、change 非法）必须报错，而不是静默派生。
func TestWrongPathRejected(t *testing.T) {
	bad := []string{
		"m/44'/60'/0'/0",     // 少一级：cast 对它是静默处理，派生出一个完全不同的地址
		"m/44'/60'/0'/0/0/0", // 多一级
		"m/44'/60'/0/0/0",    // account 漏了 hardened
		"m/44'/60'/0'/2/0",   // change 不是 0/1
		"m/44'/61'/0'/0/0",   // coin type 不是 60（那是别的链）
		"m/44'/60'/0'/0/0'",  // 地址下标 hardened
	}
	for _, s := range bad {
		p, err := ParsePath(s)
		if err != nil {
			continue // 解析层就拒绝了，同样满足"报错"
		}
		if err := ValidateBIP44Path(p); err == nil {
			t.Fatalf("ValidateBIP44Path(%q) = nil, want error", s)
		}
	}
}

// TestWrongPathGivesDifferentAddress 用具体数字说明「静默接受错误路径」的危害：
// m/44'/60'/0'/0 派生出的地址与 m/44'/60'/0'/0/0 完全不同，而且看起来同样正常。
//
// 期望值由 cast 生成：
//
//	cast wallet address --mnemonic "$M" --mnemonic-derivation-path "m/44'/60'/0'/0"
func TestWrongPathGivesDifferentAddress(t *testing.T) {
	wrong, err := ParsePath("m/44'/60'/0'/0")
	if err != nil {
		t.Fatal(err)
	}
	m, err := MasterFromMnemonic(abandonMnemonic)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Zero()
	priv, err := m.Derive(wrong)
	if err != nil {
		t.Fatal(err)
	}
	got := ChecksumHex(AddressFromPrivateKey(priv))
	const want = "0xB8Fd42000d00202DCbCF5e18d6640d656345FD6A" // cast: m/44'/60'/0'/0
	if got != want {
		t.Fatalf("wrong-path address = %s, want %s", got, want)
	}
	right, err := DeriveAddress(abandonMnemonic, 0)
	if err != nil {
		t.Fatal(err)
	}
	if ChecksumHex(right) == got {
		t.Fatal("wrong path and right path produced the same address?")
	}
}

// TestZeroMaster 覆盖清零后的使用。
func TestZeroMaster(t *testing.T) {
	m, err := MasterFromMnemonic(hardhatMnemonic)
	if err != nil {
		t.Fatal(err)
	}
	m.Zero()
	p, _ := AddressPath(0)
	if _, err := m.Derive(p); err == nil {
		t.Fatal("Derive on zeroed master should fail")
	}
}

// TestNoMnemonicInLogs 是 T7.1 验收的第三条：
// 全仓库（含测试）不得把助记词写进日志或非测试常量。
//
// 这里做的是可自动化的一半：grep internal/ 下所有 .go 文件里
// 出现 slog / log / fmt.Print 的行，断言它们不含 derievVectors 里的助记词。
// 另一半（人肉 grep 全仓库）在验收命令里跑。
func TestNoMnemonicInLogs(t *testing.T) {
	if _, err := exec.LookPath("rg"); err != nil {
		t.Skip("rg 不在 PATH 上")
	}
	// 仓库根是 ../../（本包在 internal/wallet）。
	// rg 退出码：0 = 有匹配，1 = 无匹配，2 = 出错。
	out, err := exec.Command("rg", "-n", "test test test test|abandon abandon abandon", "../../", "-g", "*.go").Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 1 {
			t.Fatalf("rg failed: %v (output %q)", err, out)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line == "" || strings.Contains(line, "test-only, never fund") {
			continue
		}
		// 本测试自身的搜索模式和「非法助记词」反例不是真实密钥。
		if strings.Contains(line, "hd_test.go") && strings.Contains(line, "abandon abandon abandon") {
			continue
		}
		if strings.Contains(line, "exec.Command") {
			continue
		}
		t.Fatalf("mnemonic appears outside a // test-only, never fund constant: %s", line)
	}
}
