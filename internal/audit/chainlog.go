// 本文件是防篡改的审计日志（蓝图 T9.3：审计日志追加写 + 周期性哈希）。
//
// # 为什么普通日志不能当审计
//
// 普通日志是「为了排查问题」写的：可以丢、可以采样、可以改级别、可以
// 被 logrotate 删掉。审计日志回答的是另一个问题：
//
//	哪把密钥、什么时间、被谁用在了哪笔数据上？
//
// 这个问题在事后（纠纷、监管、内审）要有答案，所以它必须满足两条
// 普通日志不需要满足的性质：
//
//  1. **追加写**：只能往后加，不能改也不能删。
//  2. **可验证未被篡改**：有人改了历史记录，验证必须能发现。
//
// # 哈希链怎么做到「可验证」
//
//	entry[0].hash = H(prev="#genesis"        || canonical(entry[0]))
//	entry[n].hash = H(prev=entry[n-1].hash   || canonical(entry[n]))
//
// 每条记录的哈希把上一条的哈希也吃进去，于是改动任何一条都会让
// 它之后的所有哈希失配（像区块链，只是单机不需要共识）。
//
// 周期性把它「锚定」到外部（上链、异地存储）是防「整段重写」的：
// 只存本地，攻击者可以重算整条链。锚定之后，重写历史就必须同时改外部锚点。
//
// # 为什么 canonical 编码要自己写
//
// 不能用 json.Marshal(map)：map 的键顺序在 Go 里不保证（虽然当前实现排序，
// 但那是实现细节）。哈希的输入必须逐字节确定，否则同一内容两次编码
// 得到不同哈希，验证永远失败。这里字段按固定顺序写死。
package audit

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// GenesisHash 是第一条记录的前驱哈希（固定常量，不是零值数组）。
const GenesisHash = "genesis"

// Entry 是一条审计记录。
//
// 字段刻意少而稳定：多一个字段就多一个「历史记录无法验证」的风险，
// 所以 Detail 是一个自由文本，而不是不断扩张的结构化字段。
type Entry struct {
	// Seq 是从 1 开始的序号，验证时用来发现「被删掉了一条」。
	Seq uint64 `json:"seq"`
	// At 是记录时间（UTC）。
	At time.Time `json:"at"`
	// Actor 是发起动作的主体（人 / 服务 / 密钥名）。
	Actor string `json:"actor"`
	// Action 是动作（如 "withdraw.sign"、"key.rotate"）。
	Action string `json:"action"`
	// KeyID 是涉及的密钥版本（可为空）。
	KeyID string `json:"key_id,omitempty"`
	// Subject 是被操作的数据（地址 / 交易哈希 / 请求 ID）。
	Subject string `json:"subject,omitempty"`
	// Outcome 是结果（"allow" / "deny" / "error"）。
	Outcome string `json:"outcome"`
	// Detail 是补充说明（不含密钥材料）。
	Detail string `json:"detail,omitempty"`
	// PrevHash 是上一条记录的哈希。
	PrevHash string `json:"prev_hash"`
	// Hash 是本条记录的哈希（= H(PrevHash || canonical(Entry 去掉 Hash))）。
	Hash string `json:"hash"`
}

// canonical 返回参与哈希的确定字节串。
//
// 字段顺序在这里写死，且【不含 Hash 自身】。用长度前缀而不是分隔符，
// 避免字段里含分隔符时两种内容拼出同一串（同 T9.2 缓存键的教训）。
func (e Entry) canonical() []byte {
	var b []byte
	add := func(s string) {
		b = strconv.AppendInt(b, int64(len(s)), 10)
		b = append(b, ':')
		b = append(b, s...)
	}
	add(strconv.FormatUint(e.Seq, 10))
	add(e.At.UTC().Format(time.RFC3339Nano))
	add(e.Actor)
	add(e.Action)
	add(e.KeyID)
	add(e.Subject)
	add(e.Outcome)
	add(e.Detail)
	add(e.PrevHash)
	return b
}

// ComputeHash 计算一条记录的哈希（PrevHash 必须已填）。
func ComputeHash(e Entry) string {
	h := sha256.New()
	h.Write([]byte(e.PrevHash))
	h.Write(e.canonical())
	return hex.EncodeToString(h.Sum(nil))
}

// Log 是追加写的审计日志。
//
// 每次 Append 都会 fsync：审计记录「写进页缓存但没落盘」在断电时就是丢失，
// 而这是审计最不能接受的失败方式。代价是吞吐低，但审计不是热路径。
//
// 并发安全（mu 串行化写入与哈希链推进）。
type Log struct {
	mu   sync.Mutex
	f    *os.File
	last Entry
}

// Open 打开（或创建）审计日志文件并恢复链尾。
//
// 恢复链尾的做法是把整个文件读一遍、验证并通过最后一条：
// 不信任文件里写的最后一行，只信任「我能验证到的最后一条」。
// 中途损坏直接报错，而不是从损坏处继续追加（那会把断链接上去）。
func Open(path string) (*Log, error) {
	// 先只读验证已有内容。
	if _, err := os.Stat(path); err == nil {
		if err := VerifyFile(path); err != nil {
			return nil, fmt.Errorf("audit: refusing to append to an unverifiable log: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// O_APPEND 是「追加写」在内核层的保证：并发写者的每次写都落在文件末尾，
	// 不会互相覆盖。O_CREATE 让首次运行也能用。
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	l := &Log{f: f}
	// 读回最后一条，接上哈希链。
	last, err := lastEntry(path)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	l.last = last
	return l, nil
}

// lastEntry 读出并验证文件的最后一条记录。
func lastEntry(path string) (Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = f.Close() }()
	var last Entry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	seq := uint64(0)
	prev := GenesisHash
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		e, err := parseEntry(line)
		if err != nil {
			return Entry{}, err
		}
		seq++
		if e.Seq != seq {
			return Entry{}, fmt.Errorf("audit: entry seq %d, want %d (entries deleted or reordered)", e.Seq, seq)
		}
		if e.PrevHash != prev {
			return Entry{}, fmt.Errorf("audit: entry %d prev_hash mismatch", e.Seq)
		}
		if ComputeHash(e) != e.Hash {
			return Entry{}, fmt.Errorf("audit: entry %d hash mismatch (tampered)", e.Seq)
		}
		prev = e.Hash
		last = e
	}
	if err := sc.Err(); err != nil {
		return Entry{}, err
	}
	return last, nil
}

// Append 追加一条记录并 fsync。
//
// Seq / At / PrevHash / Hash 由本方法填写，调用方只提供业务字段
// （At 为零值时取当前时间）。
func (l *Log) Append(e Entry) (Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return Entry{}, errors.New("audit: log is closed")
	}
	e.Seq = l.last.Seq + 1
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	e.At = e.At.UTC()
	e.PrevHash = l.last.Hash
	if e.Seq == 1 {
		e.PrevHash = GenesisHash
	}
	e.Hash = ComputeHash(e)

	line, err := marshalEntry(e)
	if err != nil {
		return Entry{}, err
	}
	if _, err := l.f.Write(append(line, '\n')); err != nil {
		return Entry{}, err
	}
	if err := l.f.Sync(); err != nil {
		return Entry{}, err
	}
	l.last = e
	return e, nil
}

// LastHash 返回链尾哈希（用于周期性锚定到外部）。
func (l *Log) LastHash() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.last.Hash == "" {
		return GenesisHash
	}
	return l.last.Hash
}

// Close 关闭日志。
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}

// VerifyFile 从头验证整个审计日志文件。
//
// 返回的错误精确指出第几条出问题：第几条被删、被改、被换顺序。
func VerifyFile(path string) error {
	_, err := lastEntry(path)
	return err
}

// VerifyReader 验证任意 reader（用于把日志拷到别处后离线验证）。
func VerifyReader(r io.Reader) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	seq := uint64(0)
	prev := GenesisHash
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		e, err := parseEntry(line)
		if err != nil {
			return err
		}
		seq++
		if e.Seq != seq {
			return fmt.Errorf("audit: entry seq %d, want %d", e.Seq, seq)
		}
		if e.PrevHash != prev {
			return fmt.Errorf("audit: entry %d prev_hash mismatch", e.Seq)
		}
		if ComputeHash(e) != e.Hash {
			return fmt.Errorf("audit: entry %d hash mismatch (tampered)", e.Seq)
		}
		prev = e.Hash
	}
	return sc.Err()
}

// ---- JSON 编解码（固定字段顺序，不依赖 encoding/json 的 map 顺序）----

// marshalEntry 输出单行 JSON，字段顺序与 Entry 声明一致。
func marshalEntry(e Entry) ([]byte, error) {
	var b strings.Builder
	b.WriteByte('{')
	field := func(i int, name, val string, quote bool) {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		b.WriteString(name)
		b.WriteString(`":`)
		if quote {
			b.WriteString(jsonString(val))
		} else {
			b.WriteString(val)
		}
	}
	field(0, "seq", strconv.FormatUint(e.Seq, 10), false)
	field(1, "at", e.At.UTC().Format(time.RFC3339Nano), true)
	field(2, "actor", e.Actor, true)
	field(3, "action", e.Action, true)
	field(4, "key_id", e.KeyID, true)
	field(5, "subject", e.Subject, true)
	field(6, "outcome", e.Outcome, true)
	field(7, "detail", e.Detail, true)
	field(8, "prev_hash", e.PrevHash, true)
	field(9, "hash", e.Hash, true)
	b.WriteByte('}')
	return []byte(b.String()), nil
}

// jsonString 转义一个字符串（最小实现，够审计字段用）。
func jsonString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// parseEntry 解析一行 JSON（字段固定，按顺序扫描）。
func parseEntry(line string) (Entry, error) {
	var e Entry
	fields := map[string]string{}
	for k, v := range iterJSONFields(line) {
		fields[k] = v
	}
	seq, err := strconv.ParseUint(fields["seq"], 10, 64)
	if err != nil {
		return Entry{}, fmt.Errorf("audit: bad seq in %q", line)
	}
	e.Seq = seq
	if t, err := time.Parse(time.RFC3339Nano, fields["at"]); err == nil {
		e.At = t.UTC()
	}
	e.Actor = fields["actor"]
	e.Action = fields["action"]
	e.KeyID = fields["key_id"]
	e.Subject = fields["subject"]
	e.Outcome = fields["outcome"]
	e.Detail = fields["detail"]
	e.PrevHash = fields["prev_hash"]
	e.Hash = fields["hash"]
	return e, nil
}

// iterJSONFields 是一个最小的「对象 → 键值」迭代器。
//
// 只支持本文件写出的形态（字符串值 + 一个数字值），不追求通用：
// 审计日志的格式由本文件定义，验证器与写入器必须用同一套规则。
func iterJSONFields(line string) map[string]string {
	out := map[string]string{}
	s := strings.TrimSpace(line)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return out
	}
	s = s[1 : len(s)-1]
	i := 0
	for i < len(s) {
		// 键
		if s[i] != '"' {
			return out
		}
		key, next := scanJSONString(s, i)
		i = next
		if i >= len(s) || s[i] != ':' {
			return out
		}
		i++
		// 值
		if i < len(s) && s[i] == '"' {
			val, next := scanJSONString(s, i)
			out[key] = val
			i = next
		} else {
			j := i
			for j < len(s) && s[j] != ',' {
				j++
			}
			out[key] = s[i:j]
			i = j
		}
		if i < len(s) && s[i] == ',' {
			i++
		}
	}
	return out
}

// scanJSONString 从下标 i（指向起始引号）读一个 JSON 字符串，返回解码值与结束后的下标。
func scanJSONString(s string, i int) (string, int) {
	if i >= len(s) || s[i] != '"' {
		return "", i
	}
	i++
	var b strings.Builder
	for i < len(s) {
		c := s[i]
		switch c {
		case '"':
			return b.String(), i + 1
		case '\\':
			if i+1 >= len(s) {
				return b.String(), i
			}
			n := s[i+1]
			switch n {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'u':
				if i+5 < len(s) {
					if v, err := strconv.ParseUint(s[i+2:i+6], 16, 32); err == nil {
						b.WriteRune(rune(v))
					}
					i += 4
				}
			default:
				b.WriteByte(n)
			}
			i += 2
		default:
			b.WriteByte(c)
			i++
		}
	}
	return b.String(), i
}
