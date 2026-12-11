package logs

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestAppendAndLast(t *testing.T) {
	rb := New(3)
	for i := 0; i < 5; i++ {
		rb.Append(Entry{Stream: "stdout", Content: fmt.Sprintf("line-%d", i)})
	}
	got := rb.Last(10)
	if len(got) != 3 {
		t.Fatalf("want 3 entries, got %d", len(got))
	}
	// bounded: oldest evicted, newest kept
	want := []string{"line-2", "line-3", "line-4"}
	for i, w := range want {
		if got[i].Content != w {
			t.Errorf("entry[%d] = %q, want %q", i, got[i].Content, w)
		}
	}
}

func TestLastN(t *testing.T) {
	rb := New(10)
	for i := 0; i < 10; i++ {
		rb.Append(Entry{Content: fmt.Sprintf("%d", i)})
	}
	got := rb.Last(3)
	if len(got) != 3 {
		t.Fatalf("want 3, got %d", len(got))
	}
	if got[0].Content != "7" || got[2].Content != "9" {
		t.Errorf("got %v", got)
	}
}

func TestSubscribeReceivesLiveEntries(t *testing.T) {
	rb := New(10)
	ch, cancel := rb.Subscribe()
	defer cancel()

	rb.Append(Entry{Content: "hello"})

	select {
	case e := <-ch:
		if e.Content != "hello" {
			t.Errorf("got %q", e.Content)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for entry")
	}
}

func TestSlowSubscriberDoesNotBlockWriter(t *testing.T) {
	rb := New(100)
	// subscriber that never reads
	_, cancel := rb.Subscribe()
	defer cancel()

	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			rb.Append(Entry{Content: "x"})
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Append blocked by slow subscriber")
	}
	if rb.Len() != 100 {
		t.Errorf("want 100 stored (bounded), got %d", rb.Len())
	}
}

func TestConcurrentAppend(t *testing.T) {
	rb := New(10000)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				rb.Append(Entry{Content: fmt.Sprintf("%d-%d", w, i)})
			}
		}(w)
	}
	wg.Wait()
	// 8*500 = 4000 appends into a 10000-capacity buffer → all retained
	if rb.Len() != 4000 {
		t.Errorf("want 4000, got %d", rb.Len())
	}
}

func TestCancelUnsubscribes(t *testing.T) {
	rb := New(10)
	ch, cancel := rb.Subscribe()
	cancel()
	// double cancel is safe
	cancel()

	// writing after cancel must not panic or block
	rb.Append(Entry{Content: "x"})

	select {
	case _, ok := <-ch:
		if ok {
			t.Error("expected channel closed")
		}
	default:
		// closed and drained is fine
	}
}
