package evm_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kiven/chain/vault/internal/evm"
)

// 对照向量全部由独立工具 cast 生成，不是凭记忆写的。
//
// 生成方式：
//
//	cast wallet address --private-key 0x<私钥>
//	cast to-check-sum-address 0x<小写地址>
var deriveCases = []struct {
	name       string
	privateKey string
	want       string
}{
	{
		name:       "pk1",
		privateKey: "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
		want:       "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23",
	},
	{
		name:       "pk2",
		privateKey: "0x6cbed15c793ce57650b9877cf6fa156fbef513c4e6134f022a85b1ffdd59b2a1",
		want:       "0xFFcf8FDEE72ac11b5c542428B35EEF5769C409f0",
	},
	{
		name:       "pk3",
		privateKey: "0x8f2a55949038a9610f50fb23b5883af3b4ecb3c3bb792cbcefbd1542c692be63",
		want:       "0xFE3B557E8Fb62b89F4916B721be55cEb828dBd73",
	},
}

func TestGetAddressFromPrivateKey(t *testing.T) {
	for _, tc := range deriveCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := evm.GetAddressFromPrivateKey(tc.privateKey)
			if err != nil {
				t.Fatalf("GetAddressFromPrivateKey(%s) error = %v", tc.privateKey, err)
			}
			if got != tc.want {
				t.Fatalf("address mismatch\n got: %s\nwant: %s", got, tc.want)
			}
			// 派生出的地址自身必须通过 EIP-55 校验。
			if _, ok := evm.ChecksumEIP55(got); !ok {
				t.Fatalf("derived address %s failed its own eip-55 checksum", got)
			}
		})
	}
}

func TestGetAddressFromPrivateKeyWithoutPrefix(t *testing.T) {
	const pk = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	got, err := evm.GetAddressFromPrivateKey(pk)
	if err != nil {
		t.Fatalf("GetAddressFromPrivateKey without 0x prefix error = %v", err)
	}
	if got != deriveCases[0].want {
		t.Fatalf("address mismatch\n got: %s\nwant: %s", got, deriveCases[0].want)
	}
}

func TestGetAddressFromPrivateKeyErrors(t *testing.T) {
	cases := []struct {
		name string
		pk   string
	}{
		{"too short", "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f3623"},
		{"too long", "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f36231811"},
		{"non hex", "0xzz0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"},
		{"empty", ""},
		{"zero private key", "0x0000000000000000000000000000000000000000000000000000000000000000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := evm.GetAddressFromPrivateKey(tc.pk); err == nil {
				t.Fatalf("expected error for private key %q, got nil", tc.pk)
			}
		})
	}
}

func TestGetAddressFromPrivateKeyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pk.hex")
	const pk = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	if err := os.WriteFile(path, []byte(pk), 0o600); err != nil {
		t.Fatalf("write key file: %v", err)
	}
	got, err := evm.GetAddressFromPrivateKeyFile(path)
	if err != nil {
		t.Fatalf("GetAddressFromPrivateKeyFile error = %v", err)
	}
	if got != deriveCases[0].want {
		t.Fatalf("address mismatch\n got: %s\nwant: %s", got, deriveCases[0].want)
	}
}

func TestGetAddressFromPrivateKeyFileMissing(t *testing.T) {
	if _, err := evm.GetAddressFromPrivateKeyFile(filepath.Join(t.TempDir(), "nope.hex")); err == nil {
		t.Fatal("expected error for missing key file, got nil")
	}
}

// checksumVectors 来自 `cast to-check-sum-address`，覆盖 EIP-55 参考向量、
// 全零地址、无字母地址，以及一个全小写但校验和与全大写都不匹配的地址。
var checksumVectors = []struct {
	name     string
	lower    string
	checksum string
}{
	{"eip55 ref 1", "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed", "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"},
	{"eip55 ref 2", "0xfb6916095ca1df60bb79ce92ce3ea74c37c5d359", "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359"},
	{"eip55 ref 3", "0xdbf03b407c01e7cd3cbea99509d93f8dddc8c6fb", "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB"},
	{"eip55 ref 4", "0xd1220a0cf47c7b9be7a2e6ba89f429762e7b9adb", "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb"},
	{"all zero", "0x0000000000000000000000000000000000000000", "0x0000000000000000000000000000000000000000"},
	{"all digits", "0x52908400098527886e0f7030069857d2e4169ee7", "0x52908400098527886E0F7030069857D2E4169EE7"},
	{"all letters", "0x8617e340b3d01fa5f11f306f4090fd50e238070d", "0x8617E340B3D01FA5F11F306F4090FD50E238070D"},
	{"lower and upper equal", "0xde709f2102306220921060314715629080e2fb77", "0xde709f2102306220921060314715629080e2fb77"},
	{"mixed", "0x27b1fdb04752bbc536007a920d24acb045561c26", "0x27b1fdb04752bbc536007a920d24acb045561c26"},
}

func TestChecksumEIP55(t *testing.T) {
	for _, tc := range checksumVectors {
		t.Run(tc.name, func(t *testing.T) {
			// 全小写输入：合法（无校验和形式），输出为校验和形式。
			got, ok := evm.ChecksumEIP55(tc.lower)
			if !ok {
				t.Fatalf("ChecksumEIP55(%s) ok = false, want true", tc.lower)
			}
			if got != tc.checksum {
				t.Fatalf("checksum mismatch\n got: %s\nwant: %s", got, tc.checksum)
			}

			// 校验和形式输入：合法，且幂等。
			got2, ok2 := evm.ChecksumEIP55(tc.checksum)
			if !ok2 {
				t.Fatalf("ChecksumEIP55(%s) ok = false, want true", tc.checksum)
			}
			if got2 != tc.checksum {
				t.Fatalf("checksum not idempotent\n got: %s\nwant: %s", got2, tc.checksum)
			}
		})
	}
}

// TestChecksumEIP55TamperCase 篡改校验和里任意一个字母的大小写，必须返回 false。
func TestChecksumEIP55TamperCase(t *testing.T) {
	for _, tc := range checksumVectors {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.checksum[2:]
			tampered := 0
			for i := 0; i < len(body); i++ {
				c := body[i]
				if !isASCIILetter(c) {
					continue // 数字字符无大小写，跳过
				}
				// 两种篡改：大写改小写、小写改大写。
				flips := []string{
					body[:i] + strings.ToLower(string(c)) + body[i+1:],
					body[:i] + strings.ToUpper(string(c)) + body[i+1:],
				}
				for _, bad := range flips {
					if bad == body {
						continue
					}
					if _, ok := evm.ChecksumEIP55("0x" + bad); ok {
						t.Fatalf("ChecksumEIP55(0x%s) ok = true, want false (tampered)", bad)
					}
					tampered++
				}
			}
			if tampered == 0 {
				// 全零地址不含字母，没有可篡改的大小写，跳过。
				t.Skipf("address %s contains no letters to tamper", tc.checksum)
			}
		})
	}
}

// isASCIILetter 判断是否为 a-f / A-F 中的字母（数字无大小写，无法篡改）。
func isASCIILetter(c byte) bool {
	return (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func TestChecksumEIP55Invalid(t *testing.T) {
	cases := []struct {
		name string
		addr string
	}{
		{"missing 0x prefix", "5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"},
		{"39 chars", "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAe"},
		{"41 chars", "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAedd"},
		{"empty", ""},
		{"0x only", "0x"},
		{"non hex", "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAez"},
		{"uppercase 0X prefix with tampered checksum", "0X5AAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"},
		{"wrong checksum case", "0x5AAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"},
		{"all upper but not checksum", "0x5AAEB6053F3E94C9B9A09F33669435E7EF1BEAED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := evm.ChecksumEIP55(tc.addr); ok {
				t.Fatalf("ChecksumEIP55(%s) = (%s, true), want ok=false", tc.addr, got)
			}
		})
	}
}

// TestChecksumEIP55NonHexWithCorrectLength 长度对但含非 hex 字符必须被拒。
func TestChecksumEIP55NonHexWithCorrectLength(t *testing.T) {
	addr := "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAeG"
	if len(addr) != evm.HexAddressLength {
		t.Fatalf("test vector length = %d, want %d", len(addr), evm.HexAddressLength)
	}
	if _, ok := evm.ChecksumEIP55(addr); ok {
		t.Fatal("ChecksumEIP55 accepted address with non-hex character")
	}
}
