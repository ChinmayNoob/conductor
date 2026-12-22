package coordinator

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoundsShareWork(t *testing.T) {
	var r rounds
	var wg sync.WaitGroup
	var reported, rounds, running atomic.Int64
	key := uuid.New()
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mine := reported.Add(1)
			seen := int64(0)
			r.do(key, func() {
				if running.Add(1) != 1 {
					t.Error("two rounds at once")
				}
				rounds.Add(1)
				seen = reported.Load()
				time.Sleep(5 * time.Millisecond)
				running.Add(-1)
			})
			if seen != 0 && seen < mine {
				t.Errorf("a round saw %d reports, but the caller's was number %d", seen, mine)
			}
		}()
	}
	wg.Wait()
	if n := rounds.Load(); n < 1 || n > 20 {
		t.Errorf("200 calls took %d rounds, want a few", n)
	}
	if len(r.current) != 0 {
		t.Errorf("%d keys left behind", len(r.current))
	}
}

// A call returns only after a round that began after it.
func TestRoundsSeeEveryCall(t *testing.T) {
	var r rounds
	var wg sync.WaitGroup
	var mu sync.Mutex
	key, done, published := uuid.New(), map[int]bool{}, map[int]bool{}
	for i := range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mu.Lock()
			published[i] = true
			mu.Unlock()
			r.do(key, func() {
				mu.Lock()
				defer mu.Unlock()
				for k := range published {
					done[k] = true
				}
			})
			mu.Lock()
			defer mu.Unlock()
			if !done[i] {
				t.Errorf("call %d returned before a round saw it", i)
			}
		}()
	}
	wg.Wait()
}

func TestRoundsOfDifferentKeysDontWait(t *testing.T) {
	var r rounds
	block := make(chan struct{})
	started := make(chan struct{})
	go r.do(uuid.New(), func() { close(started); <-block })
	<-started
	r.do(uuid.New(), func() {})
	close(block)
}
