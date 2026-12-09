// Package wallet 提供单地址串行派发器（蓝图 T5.3）。
package wallet

import (
	"context"
	"sync"
)

// Dispatcher 单地址串行派发器：队列 + 单 worker。
type Dispatcher struct {
	queue chan func()
	done  chan struct{}
	mu    sync.Mutex
}

// NewDispatcher 创建派发器，启动单 worker。
func NewDispatcher(buffer int) *Dispatcher {
	d := &Dispatcher{
		queue: make(chan func(), buffer),
		done:  make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *Dispatcher) run() {
	for {
		select {
		case fn := <-d.queue:
			fn()
		case <-d.done:
			return
		}
	}
}

// Submit 提交一个任务到队列（阻塞直到有空位）。
func (d *Dispatcher) Submit(ctx context.Context, fn func()) error {
	select {
	case d.queue <- fn:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop 停止派发器。
func (d *Dispatcher) Stop() {
	close(d.done)
}
