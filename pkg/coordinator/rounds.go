package coordinator

import (
	"sync"

	"github.com/google/uuid"
)

// rounds makes calls that would repeat the same work share it. A call that
// arrives while a round for its key runs waits for the next round, together
// with every other call that does: that round starts after they arrived, so
// it sees what they came to report. A hundred tasks of one run that finish
// together thus advance the run twice, not a hundred times.
type rounds struct {
	mu      sync.Mutex
	current map[uuid.UUID]*round
}

type round struct {
	done chan struct{}
	next *round // the one that calls wait for while this one runs
}

// do returns after a run of fn for the key that began after do was called.
func (r *rounds) do(key uuid.UUID, fn func()) {
	r.mu.Lock()
	var mine *round
	if running := r.current[key]; running != nil {
		if running.next != nil {
			next := running.next
			r.mu.Unlock()
			<-next.done
			return
		}
		mine = &round{done: make(chan struct{})}
		running.next = mine
		r.mu.Unlock()
		<-running.done
	} else {
		mine = &round{done: make(chan struct{})}
		if r.current == nil {
			r.current = make(map[uuid.UUID]*round)
		}
		r.current[key] = mine
		r.mu.Unlock()
	}

	defer func() {
		r.mu.Lock()
		if mine.next != nil {
			r.current[key] = mine.next
		} else {
			delete(r.current, key)
		}
		r.mu.Unlock()
		close(mine.done)
	}()
	fn()
}
