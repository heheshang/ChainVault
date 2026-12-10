// 本文件是 T8.4 的本机演练通道：把告警写成文件（jsonl），供 docker-compose
// 里的演示/验收使用，不依赖任何外部服务。
//
// # 为什么需要它
//
// webhook 与邮件都需要外部凭据；在没有这些凭据的开发机与 CI 里，
// 「三通道」至少要有一个可验证的落地实现，否则 T8.4 只能靠 fake 测试。
// FileChannel 把每条告警追加成一行 JSON，验收脚本可以直接读文件断言。
//
// # 并发安全
//
// 多个派发 worker 会同时调用 Deliver，所以写文件必须加锁。
package alert

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// FileChannel 把告警追加写入一个 JSONL 文件。
type FileChannel struct {
	// Path 是输出文件路径。
	Path string

	mu sync.Mutex
}

// Name 实现 Channel。
func (f *FileChannel) Name() string { return "file" }

// Deliver 实现 Channel：每条消息一行 JSON（含幂等键）。
func (f *FileChannel) Deliver(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 不能用匿名字段嵌入 Message：它的 MarshalJSON 会被提升，
	// 外层结构体因此只序列化 Message 本身，channel 字段会静默丢失。
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("%w: marshal: %v", ErrPermanent, err)
	}
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return fmt.Errorf("%w: unmarshal: %v", ErrPermanent, err)
	}
	obj["channel"] = f.Name()
	line, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("%w: marshal: %v", ErrPermanent, err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	fh, err := os.OpenFile(f.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = fh.Close() }()
	if _, err := fh.Write(append(line, '\n')); err != nil {
		return err
	}
	return nil
}
