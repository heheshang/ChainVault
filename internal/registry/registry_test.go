package registry

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

const testAddr = "0xAbC0000000000000000000000000000000001234"

// ------------------------------------------------------------
// 基础行为
// ------------------------------------------------------------

func TestSubscribeReceivesBroadcast(t *testing.T) {
	r := New()
	ch := r.Subscribe(testAddr)

	ev := Event{Addr: testAddr, BlockNumber: 42, Data: []byte("hello")}
	r.Broadcast(ev)

	select {
	case got := <-ch:
		if got.Addr != ev.Addr {
			t.Fatalf("Addr = %q, want %q", got.Addr, ev.Addr)
		}
		if got.BlockNumber != ev.BlockNumber {
			t.Fatalf("BlockNumber = %d, want %d", got.BlockNumber, ev.BlockNumber)
		}
		if string(got.Data) != "hello" {
			t.Fatalf("Data = %q, want %q", got.Data, "hello")
		}
	case <-time.After(time.Second):
		t.Fatal("订阅者未在超时前收到事件")
	}
}

func TestBroadcastOnlyToSubscribedAddr(t *testing.T) {
	r := New()
	chA := r.Subscribe("0xaaa")
	chB := r.Subscribe("0xbbb")

	r.Broadcast(Event{Addr: "0xaaa", BlockNumber: 1})

	select {
	case <-chA:
	case <-time.After(time.Second):
		t.Fatal("0xaaa 未收到事件")
	}

	select {
	case ev := <-chB:
		t.Fatalf("0xbbb 不该收到事件，却收到 %+v", ev)
	case <-time.After(50 * time.Millisecond):
		// 预期：收不到
	}
}

func TestNormalizeAddr(t *testing.T) {
	r := New()
	// 大写 + 空白应归一到同一地址
	ch := r.Subscribe("  0xAbC  ")
	r.Broadcast(Event{Addr: "0xabc"})

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("大小写/空白不同的同一地址未收到事件")
	}
	if n := r.SubscriberCount("0xABC"); n != 1 {
		t.Fatalf("SubscriberCount = %d, want 1", n)
	}
}

func TestZeroValueUsable(t *testing.T) {
	// 坑：map 零值不能写。零值 Registry 也必须能用。
	var r Registry
	ch := r.Subscribe(testAddr)
	r.Broadcast(Event{Addr: testAddr, BlockNumber: 7})

	select {
	case ev := <-ch:
		if ev.BlockNumber != 7 {
			t.Fatalf("BlockNumber = %d, want 7", ev.BlockNumber)
		}
	case <-time.After(time.Second):
		t.Fatal("零值 Registry 未投递事件")
	}
}

func TestSubscribeSameAddrTwiceGetsIndependentChannels(t *testing.T) {
	r := New()
	ch1 := r.Subscribe(testAddr)
	ch2 := r.Subscribe(testAddr)

	if n := r.SubscriberCount(testAddr); n != 2 {
		t.Fatalf("SubscriberCount = %d, want 2", n)
	}

	r.Broadcast(Event{Addr: testAddr, BlockNumber: 1})
	for i, ch := range []<-chan Event{ch1, ch2} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("订阅者 %d 未收到事件", i)
		}
	}
}

// ------------------------------------------------------------
// 退订
// ------------------------------------------------------------

func TestUnsubscribeStopsDelivery(t *testing.T) {
	r := New()
	ch := r.Subscribe(testAddr)

	r.Broadcast(Event{Addr: testAddr, BlockNumber: 1})
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("退订前未收到事件")
	}

	if ok := r.Unsubscribe(testAddr); !ok {
		t.Fatal("Unsubscribe 应返回 true（退订前存在订阅者）")
	}

	// 退订后再广播：该地址必须收不到
	r.Broadcast(Event{Addr: testAddr, BlockNumber: 2})

	select {
	case ev := <-ch:
		t.Fatalf("退订后仍收到事件: %+v", ev)
	case <-time.After(100 * time.Millisecond):
		// 预期：收不到
	}

	if n := r.SubscriberCount(testAddr); n != 0 {
		t.Fatalf("SubscriberCount after unsubscribe = %d, want 0", n)
	}
}

func TestUnsubscribeUnknownAddr(t *testing.T) {
	r := New()
	if ok := r.Unsubscribe("0xdeadbeef"); ok {
		t.Fatal("退订不存在的地址应返回 false")
	}
}

// ------------------------------------------------------------
// 慢消费者不阻塞 Broadcast
// ------------------------------------------------------------

func TestSlowConsumerDoesNotBlockBroadcast(t *testing.T) {
	r := New()

	slow := r.Subscribe(testAddr) // 故意不读
	fast := r.Subscribe(testAddr) // 持续读

	const total = 1000

	// 快消费者在后台消费。注意它的缓冲也只有 16，
	// 所以广播必须分成小批次、批次间留出消费时间，
	// 否则快消费者同样会因为突发流量丢事件（这正是本设计「宁可丢不可卡」的语义）。
	received := make(chan int, 1)
	go func() {
		count := 0
		for count < total {
			select {
			case <-fast:
				count++
			case <-time.After(3 * time.Second):
				received <- count
				return
			}
		}
		received <- count
	}()

	const batch = 8
	start := time.Now()
	for i := 0; i < total; i++ {
		r.Broadcast(Event{Addr: testAddr, BlockNumber: uint64(i)})
		if (i+1)%batch == 0 {
			// 给快消费者时间清空缓冲区
			time.Sleep(time.Millisecond)
		}
	}
	elapsed := time.Since(start)

	// Broadcast 不应被慢消费者拖住：慢消费者缓冲 16 条后必然开始丢弃，
	// 但整个广播循环仍应在很短时间内跑完。
	if elapsed > 2*time.Second {
		t.Fatalf("Broadcast 被慢消费者阻塞，耗时 %v", elapsed)
	}

	select {
	case n := <-received:
		if n != total {
			t.Fatalf("快消费者收到 %d 条事件，want %d", n, total)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("快消费者未在超时前收齐事件")
	}

	if r.Dropped() == 0 {
		t.Fatal("慢消费者应导致事件被丢弃（Dropped 应 > 0）")
	}
	if r.Delivered() == 0 {
		t.Fatal("应有事件被成功投递")
	}

	// 慢消费者那边最多只缓冲了 SubscriberBuffer 条
	if n := len(slow); n > SubscriberBuffer {
		t.Fatalf("慢消费者缓冲 %d 条，超过容量 %d", n, SubscriberBuffer)
	}
}

// ------------------------------------------------------------
// 并发压测
// ------------------------------------------------------------

func TestConcurrentSubscribeUnsubscribeBroadcast(t *testing.T) {
	r := New()

	const (
		goroutines = 50
		rounds     = 1000
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			addr := fmt.Sprintf("0x%04x", g%5)
			for i := 0; i < rounds; i++ {
				switch i % 3 {
				case 0:
					ch := r.Subscribe(addr)
					// 读一下，避免缓冲区堆积（Broadcast 是非阻塞的，不读也不会卡）
					select {
					case <-ch:
					default:
					}
				case 1:
					r.Unsubscribe(addr)
				case 2:
					r.Broadcast(Event{Addr: addr, BlockNumber: uint64(i)})
				}
			}
		}(g)
	}

	wg.Wait()
}

func TestConcurrentBroadcastSameAddrManySubscribers(t *testing.T) {
	r := New()

	const (
		subscribers = 50
		rounds      = 1000
	)

	// 先建立一批稳定订阅者，让广播路径真正并发
	chans := make([]<-chan Event, subscribers)
	for i := range chans {
		chans[i] = r.Subscribe(testAddr)
	}

	var consumers sync.WaitGroup
	consumers.Add(subscribers)

	// 消费者：持续读到广播结束
	done := make(chan struct{})
	for i := range chans {
		go func(ch <-chan Event) {
			defer consumers.Done()
			for {
				select {
				case <-ch:
				case <-done:
					// 广播结束，退出
					return
				}
			}
		}(chans[i])
	}

	// 广播者
	var broadcasters sync.WaitGroup
	broadcasters.Add(1)
	go func() {
		defer broadcasters.Done()
		for i := 0; i < rounds; i++ {
			r.Broadcast(Event{Addr: testAddr, BlockNumber: uint64(i)})
		}
	}()

	broadcasters.Wait()
	close(done)
	consumers.Wait()
}

func TestConcurrentUnsubscribeWhileBroadcast(t *testing.T) {
	// 专门打「退订时 close 会撞 send on closed channel」这个坑：
	// 本实现不 close channel，所以并发退订与广播不会 panic。
	r := New()

	const goroutines = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			addr := fmt.Sprintf("0x%04x", g)
			for i := 0; i < 500; i++ {
				if i%2 == 0 {
					r.Subscribe(addr)
				} else {
					r.Unsubscribe(addr)
				}
				r.Broadcast(Event{Addr: addr, BlockNumber: uint64(i)})
			}
		}(g)
	}

	wg.Wait()
}
