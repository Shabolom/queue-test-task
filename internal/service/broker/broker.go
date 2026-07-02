package broker

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type waiter struct {
	ch   chan string
	done bool
}

type queue struct {
	msgs    []string
	waiters []*waiter
}

type Broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func New() *Broker {
	return &Broker{
		queues: make(map[string]*queue),
	}
}

func (b *Broker) getQueue(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}

	return q
}

func (b *Broker) Put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)

	fmt.Printf("[PUT] queue=%s msg=%q msgs=%d waiters=%d\n",
		name, msg, len(q.msgs), len(q.waiters))

	for len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]

		if !w.done {
			w.done = true

			fmt.Printf("[PUT] deliver directly to waiter queue=%s\n", name)

			w.ch <- msg
			return
		}
	}

	q.msgs = append(q.msgs, msg)

	fmt.Printf("[PUT] enqueue queue=%s new_msgs=%d\n",
		name, len(q.msgs))
}

func (b *Broker) Get(ctx context.Context, name string, timeout time.Duration, hasTimeout bool) (string, bool) {
	b.mu.Lock()

	q := b.getQueue(name)

	fmt.Printf("[GET] queue=%s msgs=%d waiters=%d timeout=%v has_timeout=%v\n",
		name, len(q.msgs), len(q.waiters), timeout, hasTimeout)

	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]

		fmt.Printf("[GET] return queued message=%q remaining=%d\n",
			msg, len(q.msgs))

		b.mu.Unlock()

		return msg, true
	}

	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)

	fmt.Printf("[GET] waiter added total_waiters=%d\n", len(q.waiters))

	b.mu.Unlock()

	if !hasTimeout {
		fmt.Printf("[GET] no timeout -> wait forever queue=%s\n", name)

		select {
		case msg := <-w.ch:
			fmt.Printf("[GET] waiter received=%q\n", msg)
			return msg, true

		case <-ctx.Done():
			fmt.Printf("[GET] client disconnected\n")

			b.mu.Lock()
			if !w.done {
				w.done = true
				b.removeWaiter(q, w)
				fmt.Printf("[GET] waiter removed after disconnect remaining=%d\n",
					len(q.waiters))
			}
			b.mu.Unlock()

			return "", false
		}
	}

	if timeout <= 0 {
		fmt.Printf("[GET] timeout is zero -> 404\n")

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
			fmt.Printf("[GET] waiter removed after zero timeout remaining=%d\n",
				len(q.waiters))
		}
		b.mu.Unlock()

		return "", false
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-w.ch:
		fmt.Printf("[GET] waiter received=%q\n", msg)
		return msg, true

	case <-timer.C:
		fmt.Printf("[GET] timeout\n")

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
			fmt.Printf("[GET] waiter removed after timeout remaining=%d\n",
				len(q.waiters))
			b.mu.Unlock()

			return "", false
		}
		b.mu.Unlock()

		return <-w.ch, true

	case <-ctx.Done():
		fmt.Printf("[GET] client disconnected\n")

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
			fmt.Printf("[GET] waiter removed after disconnect remaining=%d\n",
				len(q.waiters))
		}
		b.mu.Unlock()

		return "", false
	}
}

func (b *Broker) removeWaiter(q *queue, target *waiter) {
	for i, w := range q.waiters {
		if w == target {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)

			fmt.Printf("[QUEUE] waiter removed index=%d remaining=%d\n",
				i, len(q.waiters))

			return
		}
	}
}
