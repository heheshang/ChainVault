// 本文件验证 T9.3 的审计日志三条性质：追加写、可验证、可发现篡改。
package audit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLastHashTracksTip 验证链尾哈希随追加变化，且空日志返回创世哈希。
func TestLastHashTracksTip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // 测试清理
	if got := l.LastHash(); got != GenesisHash {
		t.Fatalf("empty log LastHash = %q, want genesis", got)
	}
	e, err := l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	if err != nil {
		t.Fatal(err)
	}
	if got := l.LastHash(); got != e.Hash {
		t.Fatalf("LastHash = %q, want %q", got, e.Hash)
	}
}

// TestVerifyReaderMatchesVerifyFile 验证 reader 版本与文件版本结论一致。
func TestVerifyReaderMatchesVerifyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, _ := Open(path)
	_, _ = l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	_ = l.Close()

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := VerifyReader(f); err != nil {
		t.Fatalf("VerifyReader: %v", err)
	}
	// 篡改后再验证必须失败。
	data, _ := os.ReadFile(path)
	tampered := strings.Replace(string(data), "allow", "deny", 1)
	if err := os.WriteFile(path, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	f2, _ := os.Open(path)
	defer func() { _ = f2.Close() }()
	if err := VerifyReader(f2); err == nil {
		t.Fatal("want tamper error from VerifyReader")
	}
}

// TestAppendAndVerify 验证正常追加后整份日志可验证。
func TestAppendAndVerify(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := l.Append(Entry{
			Actor: "signer", Action: "withdraw.sign", KeyID: "v1",
			Subject: "0xabc", Outcome: "allow",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFile(path); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

// TestTamperDetected 验证改动任意一条都会被验证发现。
func TestTamperDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, _ := Open(path)
	for i := 0; i < 3; i++ {
		_, _ = l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	}
	_ = l.Close()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	// 改中间一条的 outcome 字段（内容变了但哈希没变 → 必须被查出）。
	lines[1] = strings.Replace(lines[1], `"outcome":"allow"`, `"outcome":"deny"`, 1)
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	err = VerifyFile(path)
	if err == nil {
		t.Fatal("tampered log must fail verification")
	}
	if !strings.Contains(err.Error(), "hash mismatch") && !strings.Contains(err.Error(), "prev_hash") {
		t.Fatalf("unexpected verify error: %v", err)
	}
}

// TestDeletionDetected 验证删掉一条会被序号检查发现。
func TestDeletionDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, _ := Open(path)
	for i := 0; i < 4; i++ {
		_, _ = l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	}
	_ = l.Close()

	raw, _ := os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	// 删掉第二条。
	lines = append(lines[:1], lines[2:]...)
	_ = os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600)

	if err := VerifyFile(path); err == nil {
		t.Fatal("deleted entry must fail verification (seq gap)")
	}
}

// TestReopenContinuesChain 验证重启后链能接上（不是从 genesis 重来）。
func TestReopenContinuesChain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, _ := Open(path)
	e1, _ := l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	_ = l.Close()

	l2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l2.Close() }()
	e2, err := l2.Append(Entry{Actor: "b", Action: "act", Outcome: "allow"})
	if err != nil {
		t.Fatal(err)
	}
	if e2.Seq != 2 {
		t.Fatalf("seq after reopen = %d, want 2", e2.Seq)
	}
	if e2.PrevHash != e1.Hash {
		t.Fatalf("prev_hash after reopen = %s, want %s", e2.PrevHash, e1.Hash)
	}
}

// TestOpenRefusesTampered 验证打开被篡改的日志会拒绝（不把断链接上去）。
func TestOpenRefusesTampered(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	l, _ := Open(path)
	_, _ = l.Append(Entry{Actor: "a", Action: "act", Outcome: "allow"})
	_ = l.Close()

	raw, _ := os.ReadFile(path)
	_ = os.WriteFile(path, []byte(strings.Replace(string(raw), `"actor":"a"`, `"actor":"z"`, 1)), 0o600)

	if _, err := Open(path); err == nil {
		t.Fatal("Open must refuse an unverifiable log")
	}
}

// TestDeterministicHash 验证哈希输入是确定的（同内容同哈希）。
func TestDeterministicHash(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	e := Entry{Seq: 1, At: at, Actor: "a", Action: "x", PrevHash: GenesisHash}
	h1 := ComputeHash(e)
	h2 := ComputeHash(e)
	if h1 != h2 {
		t.Fatal("hash is not deterministic")
	}
	e2 := e
	e2.Detail = "changed"
	if ComputeHash(e) == ComputeHash(e2) {
		t.Fatal("different content must give different hash")
	}
}
