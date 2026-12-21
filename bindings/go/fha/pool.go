package fha

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// WorkerPool multiplexes many FHA Groups onto a fixed number of OS-pinned
// worker threads. Each Group opened with Options.Pool is bound to exactly one
// worker thread for its entire lifetime (satisfying native FHA's single-owner
// OS-thread invariant), allowing hundreds of metadata/control groups to share
// a handful of OS threads instead of spawning 1 OS thread per Group.
type WorkerPool struct {
	workers []*poolWorker
	next    atomic.Uint64
	mu      sync.Mutex
	closed  bool
}

type poolTask struct {
	fn func()
}

type poolGroupEntry struct {
	g           *Group
	n           *native
	maintenance error
}

type poolWorker struct {
	tasks  chan poolTask
	stop   chan struct{}
	done   chan struct{}
	groups map[*Group]*poolGroupEntry
}

// NewWorkerPool starts size OS-thread-pinned FHA workers (default runtime.GOMAXPROCS(0)).
func NewWorkerPool(size int) *WorkerPool {
	if size <= 0 {
		size = runtime.GOMAXPROCS(0)
	}
	if size < 1 {
		size = 1
	}
	p := &WorkerPool{workers: make([]*poolWorker, size)}
	for i := 0; i < size; i++ {
		w := &poolWorker{
			tasks:  make(chan poolTask, 4096),
			stop:   make(chan struct{}),
			done:   make(chan struct{}),
			groups: make(map[*Group]*poolGroupEntry),
		}
		p.workers[i] = w
		go w.loop()
	}
	return p
}

// Size returns the number of OS-pinned worker threads in this pool.
func (p *WorkerPool) Size() int { return len(p.workers) }

// Close stops all worker threads after draining queued operations.
// Callers should Close all Groups bound to this pool first.
func (p *WorkerPool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	for _, w := range p.workers {
		close(w.stop)
		<-w.done
	}
}

func (p *WorkerPool) pick() *poolWorker {
	idx := p.next.Add(1) - 1
	return p.workers[idx%uint64(len(p.workers))]
}

func (w *poolWorker) submit(fn func()) bool {
	select {
	case w.tasks <- poolTask{fn: fn}:
		return true
	case <-w.stop:
		return false
	}
}

func (w *poolWorker) loop() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(w.done)

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case t := <-w.tasks:
			t.fn()
		case <-ticker.C:
			for _, entry := range w.groups {
				entry.g.window.Store(nil)
				entry.maintenance = entry.n.control(tick)
				entry.g.window.Store(entry.n.window())
			}
		case <-w.stop:
			// Drain any remaining queued tasks before exiting.
			for {
				select {
				case t := <-w.tasks:
					t.fn()
				default:
					return
				}
			}
		}
	}
}

// openInPool registers g on one pinned OS worker thread in p.
func (g *Group) openInPool(p *WorkerPool, o Options, fsm FSM) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrClosed
	}
	w := p.pick()
	p.mu.Unlock()

	g.poolWorker = w
	ready := make(chan error, 1)
	if !w.submit(func() {
		n, err := newNative(o, fsm)
		if err != nil {
			ready <- err
			return
		}
		w.groups[g] = &poolGroupEntry{g: g, n: n}
		g.window.Store(n.window())
		ready <- nil
	}) {
		return ErrClosed
	}
	if err := <-ready; err != nil {
		return err
	}
	go g.dispatchToPool(w)
	return nil
}

// dispatchToPool batches requests from g.queue and runs them on g's assigned
// pinned OS worker thread w, preserving exact FIFO order and batch pipelining.
func (g *Group) dispatchToPool(w *poolWorker) {
	defer close(g.done)
	for {
		r, ok := <-g.queue
		if !ok {
			closed := make(chan error, 1)
			if w.submit(func() {
				entry := w.groups[g]
				delete(w.groups, g)
				g.window.Store(nil)
				if entry != nil {
					closed <- entry.n.close()
				} else {
					closed <- nil
				}
			}) {
				g.closeErr = <-closed
			}
			return
		}

		// Coalesce consecutive proposals already queued in g.queue into one worker turn.
		if r.op == propose {
			batch := make([]request, 1, 32)
			batch[0] = r
		collect:
			for len(batch) < maxBatch {
				select {
				case next, ok := <-g.queue:
					if !ok {
						// Put close handling after this batch executes.
						g.execPoolProposalBatch(w, batch)
						closed := make(chan error, 1)
						if w.submit(func() {
							entry := w.groups[g]
							delete(w.groups, g)
							g.window.Store(nil)
							if entry != nil {
								closed <- entry.n.close()
							} else {
								closed <- nil
							}
						}) {
							g.closeErr = <-closed
						}
						return
					}
					if next.op == propose {
						batch = append(batch, next)
						continue
					}
					g.execPoolProposalBatch(w, batch)
					g.execPoolControl(w, next)
					batch = nil
					break collect
				default:
					break collect
				}
			}
			if len(batch) > 0 {
				g.execPoolProposalBatch(w, batch)
			}
			continue
		}
		g.execPoolControl(w, r)
	}
}

func (g *Group) execPoolProposalBatch(w *poolWorker, batch []request) {
	done := make(chan struct{})
	if !w.submit(func() {
		defer close(done)
		entry := w.groups[g]
		if entry == nil {
			for _, r := range batch {
				g.finish(r, Result{Err: ErrClosed})
			}
			return
		}
		n := entry.n
		var ids []uint64
		var jobs []request
		for _, r := range batch {
			if err := r.ctx.Err(); err != nil {
				g.finish(r, Result{Err: err})
				continue
			}
			if r.term != nil {
				if err := n.checkTerm(*r.term); err != nil {
					g.finish(r, Result{Err: err})
					continue
				}
			}
			if len(jobs) == 0 {
				g.window.Store(nil)
			}
			id, err := n.submit(r.data)
			if err != nil {
				g.finish(r, Result{Err: err})
				continue
			}
			ids = append(ids, id)
			jobs = append(jobs, r)
		}
		for j, job := range jobs {
			id, v := n.poll()
			if id != ids[j] {
				v = Result{Err: ErrUnavailable}
			}
			g.finish(job, v)
		}
		g.window.Store(n.window())
	}) {
		for _, r := range batch {
			g.finish(r, Result{Err: ErrClosed})
		}
		return
	}
	<-done
}

func (g *Group) execPoolControl(w *poolWorker, r request) {
	done := make(chan struct{})
	if !w.submit(func() {
		defer close(done)
		entry := w.groups[g]
		if entry == nil {
			g.finish(r, Result{Err: ErrClosed})
			return
		}
		n := entry.n
		var res Result
		if res.Err = r.ctx.Err(); res.Err == nil {
			switch r.op {
			case read:
				res.Value, res.Err = n.read(r.read)
			case inspect:
				res.status, res.Err = n.status()
				res.status.MaintenanceError = entry.maintenance
			case getMembers:
				res.members, res.Err = n.members()
			case changeMemberOp:
				g.window.Store(nil)
				res.Err = n.changeMember(*r.memberChange)
				g.window.Store(n.window())
			default:
				g.window.Store(nil)
				res.Err = n.control(r.op)
				g.window.Store(n.window())
			}
		}
		g.finish(r, res)
	}) {
		g.finish(r, Result{Err: ErrClosed})
		return
	}
	<-done
}
