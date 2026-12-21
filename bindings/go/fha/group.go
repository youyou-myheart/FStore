// Package fha embeds one FStore replicated state machine per group. Its five
// voter positions are FServers. Application processes are leader candidates
// and followers, not additional storage voters.
package fha

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed      = errors.New("FHA group closed")
	ErrBusy        = errors.New("FHA queue full")
	ErrInvalid     = errors.New("invalid FHA request")
	ErrNotLeader   = errors.New("not FHA leader")
	ErrNoLease     = errors.New("invalid FHA read lease")
	ErrConflict    = errors.New("FHA conflict")
	ErrUnavailable = errors.New("FHA unavailable")
	ErrCorrupt     = errors.New("corrupt FHA state")
	ErrFSM         = errors.New("FHA callback failed")
)

const (
	// MaxCommandBytes leaves room for the FHA framing in one log chunk.
	MaxCommandBytes = (4 << 20) - 45
	maxPendingBytes = 64 << 20
	maxBatch        = 2048
)

// FSM callbacks are serialized on the native group's owner. Do not call back
// into the group. Apply must be atomic. Snapshot must produce identical bytes
// on all replicas for a given LSN. Restore(0,nil or empty) resets all state.
type FSM interface {
	Apply(lsn uint64, command []byte) error
	Snapshot(lsn uint64) ([]byte, error)
	Restore(lsn uint64, snapshot []byte) error
}

// Validator may reject malformed input before logging. Validation must be
// independent of mutable state: earlier proposals may still be in flight.
type Validator interface{ Validate(command []byte) error }

// StreamingFSM is an optional extension of FSM for arbitrarily large snapshots
// (> 64 MiB). When implemented, Checkpoint streams fragments directly to FHA
// storage and Restore streams chunks back without buffering the full image.
type StreamingFSM interface {
	FSM
	SnapshotTo(lsn uint64, write func(chunk []byte) error) error
	RestoreBegin(lsn uint64, totalBytes uint64) error
	RestoreChunk(lsn uint64, chunk []byte) error
	RestoreEnd(lsn uint64) error
}

// MemberChange describes an online voter membership change on a running FHA group.
type MemberChange struct {
	ChangeID     string
	Epoch        uint64
	NewRoot      string
	ManifestID   string
	NewVoters    [5]string
	ExcludedMask uint32
}

type Options struct {
	// Set Master for cluster allocation & live topology subscription, or a unique ShardID for standalone deployment.
	Master        string
	ShardID       uint32
	Provision     bool // Register the group with Master before initial Bootstrap.
	Group, NodeID string
	Voters        [5]string     // initial ordered list of distinct FServer IPv4:port endpoints
	RPCTimeout    time.Duration // default 100ms
	AutoElection  bool          // only after explicit provisioning, never auto-bootstrap
	// Optional shared OS-thread worker pool so hundreds of groups share N OS threads.
	Pool *WorkerPool
}

type Status struct {
	Leader, Readable                                      bool
	ConfigEpoch, Slot, LastLSN, AppliedLSN, CheckpointLSN uint64
	MaintenanceError                                      error // latest periodic follow/renewal error, cleared on success
}
type Result struct {
	LSN     uint64
	Value   []byte
	Err     error
	status  Status
	members [5]string
}

const (
	propose = 100 + iota
	inspect
	read
	getMembers
	changeMemberOp
)

type request struct {
	op           int
	ctx          context.Context
	data         []byte
	term         *Term
	memberChange *MemberChange
	read         func() ([]byte, error)
	reply        chan Result
}

type leaseWindow struct {
	term           Term
	sent, deadline int64
}

func (w *leaseWindow) valid(now int64) bool {
	return w != nil && w.sent >= 0 && now >= w.sent && now < w.deadline
}

type Group struct {
	window     atomic.Pointer[leaseWindow] // immutable, published only by the pinned owner
	mu         sync.RWMutex
	closed     bool
	pending    atomic.Int64
	queue      chan request
	done       chan struct{}
	closeErr   error
	poolWorker *poolWorker
}

// Open starts a pinned owner (or attaches to Options.Pool), automatic heartbeat
// renewal and follower tailing. Provision a new group once with Bootstrap, then
// Campaign or use AutoElection. Reopen an existing group without Bootstrap.
func Open(o Options, fsm FSM) (*Group, error) {
	if fsm == nil {
		return nil, ErrInvalid
	}
	g := &Group{queue: make(chan request, maxBatch), done: make(chan struct{})}
	if o.Pool != nil {
		if err := g.openInPool(o.Pool, o, fsm); err != nil {
			return nil, err
		}
		return g, nil
	}
	ready := make(chan error, 1)
	go g.run(o, fsm, ready)
	if err := <-ready; err != nil {
		return nil, err
	}
	return g, nil
}

func (g *Group) enqueue(r request) <-chan Result {
	r.reply = make(chan Result, 1)
	reject := func(err error) <-chan Result { r.reply <- Result{Err: err}; return r.reply }
	if err := r.ctx.Err(); err != nil {
		return reject(err)
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closed {
		return reject(ErrClosed)
	}
	size := int64(len(r.data))
	if r.op == propose && (size == 0 || size > MaxCommandBytes) || r.op == read && r.read == nil {
		return reject(ErrInvalid)
	}
	if g.pending.Add(size) > maxPendingBytes {
		g.pending.Add(-size)
		return reject(ErrBusy)
	}
	r.data = bytes.Clone(r.data)
	select {
	case g.queue <- r:
		return r.reply
	default:
		g.pending.Add(-size)
		return reject(ErrBusy)
	}
}
func (g *Group) finish(r request, v Result) {
	g.pending.Add(-int64(len(r.data)))
	r.reply <- v
}

// Drain proposals ahead of a read/control, preserving the submission order.
// The native queue retains the original 128-entry aggregation and pipelining.
func (g *Group) run(o Options, fsm FSM, ready chan<- error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(g.done)
	n, err := newNative(o, fsm)
	ready <- err
	if err != nil {
		return
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	// Only the pinned owner mutates the native group. Invalidate before
	// entering C (including callbacks and error paths), publish only after
	// all journal entries are applied and no more polls are outstanding.
	control := func(op int) error {
		g.window.Store(nil)
		err := n.control(op)
		g.window.Store(n.window())
		return err
	}
	var maintenance error
	var ids [maxBatch]uint64
	var jobs [maxBatch]request
	count := 0
	drain := func() {
		if count == 0 {
			return
		}
		for j := 0; j < count; j++ {
			id, v := n.poll()
			if id != ids[j] {
				v = Result{Err: ErrUnavailable}
			}
			g.finish(jobs[j], v)
			jobs[j] = request{}
		}
		count = 0
		g.window.Store(n.window())
	}
	for {
		var r request
		var ok bool
		if count > 0 {
			select {
			case <-ticker.C:
				drain()
				maintenance = control(tick)
				continue
			case r, ok = <-g.queue:
			default:
				drain()
				continue
			}
		} else {
			select {
			case <-ticker.C:
				maintenance = control(tick)
				continue
			case r, ok = <-g.queue:
			}
		}
		if !ok {
			drain()
			g.window.Store(nil)
			g.closeErr = n.close()
			return
		}
		if err := r.ctx.Err(); err != nil {
			g.finish(r, Result{Err: err})
			continue
		}
		if r.op == propose {
			// Compare on the group owner immediately before native submission.
			// No tick, election or control can interleave with this check.
			if r.term != nil {
				if err := n.checkTerm(*r.term); err != nil {
					g.finish(r, Result{Err: err})
					continue
				}
			}
			if count == 0 {
				g.window.Store(nil)
			}
			id, err := n.submit(r.data)
			if err != nil {
				if count == 0 {
					g.window.Store(n.window())
				}
				g.finish(r, Result{Err: err})
				continue
			}
			ids[count], jobs[count] = id, r
			count++
			if count == len(jobs) {
				drain()
			}
			continue
		}
		drain()
		var res Result
		if res.Err = r.ctx.Err(); res.Err == nil {
			switch r.op {
			case read:
				res.Value, res.Err = n.read(r.read)
			case inspect:
				res.status, res.Err = n.status()
				res.status.MaintenanceError = maintenance
			case getMembers:
				res.members, res.Err = n.members()
			case changeMemberOp:
				g.window.Store(nil)
				res.Err = n.changeMember(*r.memberChange)
				g.window.Store(n.window())
			default:
				res.Err = control(r.op)
			}
		}
		g.finish(r, res)
	}
}

// Close stops admission and drains outstanding proposals before destroying the
// FSM handle. It does not append a voluntary step-down.
func (g *Group) Close() error {
	g.mu.Lock()
	if !g.closed {
		g.closed = true
		close(g.queue)
	}
	g.mu.Unlock()
	<-g.done
	return g.closeErr
}

func wait(ctx context.Context, ch <-chan Result) Result {
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		return Result{Err: ctx.Err()}
	}
}
func (g *Group) control(ctx context.Context, op int) Result {
	return wait(ctx, g.enqueue(request{ctx: ctx, op: op}))
}
func (g *Group) Bootstrap(ctx context.Context) error  { return g.control(ctx, bootstrap).Err }
func (g *Group) Campaign(ctx context.Context) error   { return g.control(ctx, campaign).Err }
func (g *Group) StepDown(ctx context.Context) error   { return g.control(ctx, stepDown).Err }
func (g *Group) CatchUp(ctx context.Context) error    { return g.control(ctx, catchUp).Err }
func (g *Group) Checkpoint(ctx context.Context) error { return g.control(ctx, checkpoint).Err }
// RefreshTopology pulls the latest metaspace PG routes from FMaster immediately.
func (g *Group) RefreshTopology(ctx context.Context) error { return g.control(ctx, refreshTopology).Err }
// ChangeMember executes an online voter membership change on this FHA group.
func (g *Group) ChangeMember(ctx context.Context, change MemberChange) error {
	mc := change
	return wait(ctx, g.enqueue(request{ctx: ctx, op: changeMemberOp, memberChange: &mc})).Err
}
// Members returns the 5 currently active voter endpoints for this group.
func (g *Group) Members(ctx context.Context) ([5]string, error) {
	r := g.control(ctx, getMembers)
	return r.members, r.Err
}
func (g *Group) Status(ctx context.Context) (Status, error) {
	r := g.control(ctx, inspect)
	return r.status, r.Err
}

// ReadTerm authorizes access to separately synchronized application data.
// Compare the term again after the read and discard results on any error.
// It is not a queue barrier and never grants direct access to the group FSM.
// Use Read for the FSM and Status for ordered diagnostics.
func (g *Group) ReadTerm(ctx context.Context) (Term, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Term{}, err
		}
		g.mu.RLock()
		if g.closed {
			g.mu.RUnlock()
			return Term{}, ErrClosed
		}
		w := g.window.Load()
		// A fresh pointer is published on every renewal. Recheck identity
		// after sampling the clock so a paused reader cannot reuse a revoked lease.
		if w != nil && w.valid(bootTimeNS()) && g.window.Load() == w {
			g.mu.RUnlock()
			return w.term, nil
		}
		g.mu.RUnlock()
		// Join the ordered path through an in-flight mutation. A queued
		// reply can itself become stale while the reader is descheduled,
		// so only the live window above may authorize the read.
		s, err := g.Status(ctx)
		if err != nil {
			return Term{}, err
		}
		if !s.Leader {
			return Term{}, ErrNotLeader
		}
		if !s.Readable || g.window.Load() == w {
			return Term{}, ErrNoLease
		}
	}
}

// ProposeAsync copies the command and sends exactly one completion. Once sent
// to storage, cancellation cannot undo a durable command.
func (g *Group) ProposeAsync(ctx context.Context, command []byte) <-chan Result {
	return g.enqueue(request{ctx: ctx, op: propose, data: command})
}

// Term identifies a leadership generation within a group. Slot zero is valid.
type Term struct{ ConfigEpoch, Slot uint64 }

// ProposeInTermAsync rejects delayed work when this process has since been
// re-elected. The group must also have a valid read lease at admission.
func (g *Group) ProposeInTermAsync(ctx context.Context, term Term, command []byte) <-chan Result {
	return g.enqueue(request{ctx: ctx, op: propose, term: &term, data: command})
}
func (g *Group) Propose(ctx context.Context, command []byte) (uint64, error) {
	r := wait(ctx, g.ProposeAsync(ctx, command))
	return r.LSN, r.Err
}

// ReadAsync invokes a pure, nonblocking local FSM lookup. Its result is copied
// and returned only after a second check of the complete term and read lease.
// Once started, lookup may run to completion after ctx is canceled.
func (g *Group) ReadAsync(ctx context.Context, lookup func() ([]byte, error)) <-chan Result {
	return g.enqueue(request{ctx: ctx, op: read, read: lookup})
}
func (g *Group) Read(ctx context.Context, lookup func() ([]byte, error)) ([]byte, error) {
	r := wait(ctx, g.ReadAsync(ctx, lookup))
	return r.Value, r.Err
}
