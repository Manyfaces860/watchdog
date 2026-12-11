package logs

import (
	"sync"
	"time"
)

// Entry is a single captured log line.
type Entry struct {
	Time    time.Time `json:"time"`
	Stream  string    `json:"stream"` // "stdout" or "stderr"
	Content string    `json:"content"`
}

// RingBuffer is a bounded, thread-safe log buffer with non-blocking
// subscriber fan-out. Slow consumers never block the writer.
type RingBuffer struct {
	mu      sync.RWMutex
	entries []Entry
	head    int // index of oldest entry when full
	size    int
	count   int

	subMu sync.Mutex
	subs  map[chan Entry]struct{}
}

// New returns a RingBuffer that holds at most size entries.
func New(size int) *RingBuffer {
	if size <= 0 {
		size = 1000
	}
	return &RingBuffer{
		entries: make([]Entry, size),
		size:    size,
		subs:    make(map[chan Entry]struct{}),
	}
}

// Append stores an entry and fans it out to subscribers without blocking.
func (rb *RingBuffer) Append(e Entry) {
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	rb.mu.Lock()
	if rb.count < rb.size {
		rb.entries[(rb.head+rb.count)%rb.size] = e
		rb.count++
	} else {
		rb.entries[rb.head] = e
		rb.head = (rb.head + 1) % rb.size
	}
	rb.mu.Unlock()

	rb.subMu.Lock()
	for ch := range rb.subs {
		select {
		case ch <- e:
		default: // drop for slow consumers
		}
	}
	rb.subMu.Unlock()
}

// Last returns up to n most recent entries, oldest first.
func (rb *RingBuffer) Last(n int) []Entry {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	if n <= 0 || n > rb.count {
		n = rb.count
	}
	out := make([]Entry, 0, n)
	start := (rb.head + rb.count - n) % rb.size
	for i := 0; i < n; i++ {
		out = append(out, rb.entries[(start+i)%rb.size])
	}
	return out
}

// Len returns the number of stored entries.
func (rb *RingBuffer) Len() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.count
}

// Subscribe registers a live log consumer. The channel is drained by the
// caller; if the caller is too slow, lines are dropped for it only.
// Call the returned cancel func to unsubscribe (idempotent).
func (rb *RingBuffer) Subscribe() (<-chan Entry, func()) {
	ch := make(chan Entry, 64)
	rb.subMu.Lock()
	rb.subs[ch] = struct{}{}
	rb.subMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			rb.subMu.Lock()
			delete(rb.subs, ch)
			rb.subMu.Unlock()
			close(ch)
		})
	}
	return ch, cancel
}
