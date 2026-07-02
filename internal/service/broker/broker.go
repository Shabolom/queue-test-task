package broker

import (
	"context"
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

	for len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]

		if !w.done {
			w.done = true

			w.ch <- msg
			return
		}
	}

	q.msgs = append(q.msgs, msg)
}

func (b *Broker) Get(ctx context.Context, name string, timeout time.Duration, hasTimeout bool) (string, bool) {
	b.mu.Lock()

	q := b.getQueue(name)

	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]

		b.mu.Unlock()

		return msg, true
	}

	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)

	b.mu.Unlock()

	if !hasTimeout {

		select {
		case msg := <-w.ch:
			return msg, true

		case <-ctx.Done():

			b.mu.Lock()
			if !w.done {
				w.done = true
				b.removeWaiter(q, w)
			}
			b.mu.Unlock()

			return "", false
		}
	}

	if timeout <= 0 {

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
		}
		b.mu.Unlock()

		return "", false
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-w.ch:

		return msg, true

	case <-timer.C:

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
			b.mu.Unlock()

			return "", false
		}
		b.mu.Unlock()

		return <-w.ch, true

	case <-ctx.Done():

		b.mu.Lock()
		if !w.done {
			w.done = true
			b.removeWaiter(q, w)
		}
		b.mu.Unlock()

		return "", false
	}
}

func (b *Broker) removeWaiter(q *queue, target *waiter) {
	for i, w := range q.waiters {
		if w == target {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return
		}
	}
}
