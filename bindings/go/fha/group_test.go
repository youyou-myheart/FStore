package fha

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// A deterministic application FSM. Each command is a length-delimited binary
// record. It deliberately has no dependency on the FStore KV command codec.
type journal struct {
	mu            sync.Mutex
	data          []byte
	lsn, restored uint64
	failApply     bool
}

func (f *journal) Validate(command []byte) error {
	if string(command) == "invalid" {
		return errors.New("malformed operation")
	}
	if string(command) == "panic" {
		panic("invalid validator")
	}
	if string(command) == "panic-nil" {
		panic(nil)
	}
	return nil
}
func (f *journal) Apply(lsn uint64, command []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failApply {
		return errors.New("injected apply error")
	}
	if f.lsn+1 != lsn {
		return fmt.Errorf("wrong LSN %d after %d", lsn, f.lsn)
	}
	f.data = binary.BigEndian.AppendUint32(f.data, uint32(len(command)))
	f.data = append(f.data, command...)
	f.lsn = lsn
	return nil
}
func (f *journal) Snapshot(lsn uint64) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lsn != lsn {
		return nil, errors.New("snapshot not on apply boundary")
	}
	return bytes.Clone(f.data), nil
}
func (f *journal) Restore(lsn uint64, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lsn, f.restored, f.data = lsn, lsn, data
	return nil
}
func (f *journal) state() ([]byte, uint64, uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.Clone(f.data), f.lsn, f.restored
}

func TestInvalidOptions(t *testing.T) {
	valid := Options{ShardID: 1, Group: "app", NodeID: "go1", Voters: [5]string{"127.0.0.1:6001", "127.0.0.1:6002", "127.0.0.1:6003", "127.0.0.1:6004", "127.0.0.1:6005"}}
	for _, modify := range []func(*Options){
		func(o *Options) { o.ShardID = 0 }, func(o *Options) { o.ShardID = 1 << 20 },
		func(o *Options) { o.Master = "127.0.0.1:18000" }, func(o *Options) { o.Provision = true },
		func(o *Options) { o.Group = "bad/name" }, func(o *Options) { o.NodeID = "one\x00two" },
		func(o *Options) { o.Voters[4] = o.Voters[0] }, func(o *Options) { o.Voters[4] = "127.0.0.1:06001" },
		func(o *Options) { o.Voters[3] = "" }, func(o *Options) { o.RPCTimeout = -time.Second },
		func(o *Options) { o.AutoElection = true; o.RPCTimeout = time.Second },
	} {
		bad := valid
		modify(&bad)
		if g, err := Open(bad, &journal{}); !errors.Is(err, ErrInvalid) {
			if g != nil {
				g.Close()
			}
			t.Fatal(bad, err)
		}
	}
	if _, err := Open(valid, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}
func TestReadTermWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &leaseWindow{Term{9, 0}, 100, 200}
	if w.valid(-1) || w.valid(99) || !w.valid(100) || !w.valid(199) || w.valid(200) {
		t.Fatal("invalid lease boundaries")
	}
	// There is no owner goroutine. Even an empty or full owner queue must
	// not prevent an independent read during a valid local lease.
	g := &Group{queue: make(chan request)}
	now := bootTimeNS()
	if now < 0 {
		t.Fatal("could not read lease clock")
	}
	w.sent, w.deadline = now, now+int64(time.Second)
	g.window.Store(w)
	if got, err := g.ReadTerm(ctx); err != nil || got != w.term {
		t.Fatal(got, err)
	}
	g.window.Store(&leaseWindow{w.term, 0, now})
	if _, err := g.ReadTerm(ctx); !errors.Is(err, ErrBusy) {
		t.Fatal("expired snapshot bypassed ordered inspection", err)
	}
	g.window.Store(w)
	cancel()
	if _, err := g.ReadTerm(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	g.closed = true
	if _, err := g.ReadTerm(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestQueueLimits(t *testing.T) {
	g := Group{queue: make(chan request, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if v := <-g.ProposeAsync(ctx, []byte("x")); !errors.Is(v.Err, context.Canceled) {
		t.Fatal(v)
	}
	ctx = context.Background()
	if v := <-g.ProposeAsync(ctx, nil); !errors.Is(v.Err, ErrInvalid) {
		t.Fatal(v)
	}
	if v := <-g.ProposeAsync(ctx, make([]byte, MaxCommandBytes+1)); !errors.Is(v.Err, ErrInvalid) {
		t.Fatal(v)
	}
	if v := <-g.ReadAsync(ctx, nil); !errors.Is(v.Err, ErrInvalid) {
		t.Fatal(v)
	}
	cmd := []byte("one")
	ch := g.ProposeAsync(ctx, cmd)
	cmd[0] = 'z'
	if v := <-g.ProposeAsync(ctx, []byte("two")); !errors.Is(v.Err, ErrBusy) {
		t.Fatal(v)
	}
	req := <-g.queue
	if string(req.data) != "one" {
		t.Fatal("lost input ownership")
	}
	g.finish(req, Result{LSN: 1})
	if r := <-ch; r.LSN != 1 || g.pending.Load() != 0 {
		t.Fatal(r)
	}
	g.pending.Store(maxPendingBytes)
	if v := <-g.ProposeAsync(ctx, []byte("a")); !errors.Is(v.Err, ErrBusy) {
		t.Fatal(v)
	}
}

func openTest(t *testing.T, o Options, f FSM) *Group {
	t.Helper()
	g, err := Open(o, f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	})
	return g
}
func eventually(t *testing.T, g *Group, pred func(Status) bool) Status {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	var status Status
	for ctx.Err() == nil {
		s, err := g.Status(ctx)
		if err != nil {
			t.Fatal(status, err)
		}
		status = s
		if pred(s) {
			return s
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("timeout", status)
	return status
}
func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func endpoints(t *testing.T, name string) Options {
	t.Helper()
	voters := os.Getenv("FSTORE_FHA_TEST_VOTERS")
	if voters == "" {
		t.Skip("requires isolated fha_sdk_onebox")
	}
	servers := strings.Split(voters, ",")
	if len(servers) != 5 {
		t.Fatal(servers)
	}
	ids := map[string]uint32{"sdk-journal": 1, "sdk-drain": 2, "sdk-apply-error": 3, "sdk-voters": 4}
	o := Options{ShardID: ids[name], Group: name, NodeID: "candidate-a"}
	copy(o.Voters[:], servers)
	return o
}

func TestOneboxApplication(t *testing.T) {
	o := endpoints(t, "sdk-journal")
	ctx := context.Background()
	primary := &journal{}
	a := openTest(t, o, primary)
	check(t, a.Bootstrap(ctx))
	check(t, a.Campaign(ctx))
	first, err := a.ReadTerm(ctx)
	check(t, err)
	status, err := a.Status(ctx)
	check(t, err)
	if first != (Term{status.ConfigEpoch, status.Slot}) || !status.Readable {
		t.Fatal("initial lease disagrees with ordered status", first, status)
	}
	if err := a.Bootstrap(ctx); err == nil {
		t.Fatal("existing history overwritten")
	}
	for _, bad := range []string{"invalid", "panic", "panic-nil"} {
		if _, err := a.Propose(ctx, []byte(bad)); !errors.Is(err, ErrFSM) {
			t.Fatal(err)
		}
	}
	const batch = 260
	futures := make([]<-chan Result, batch)
	var expected journal
	for i := range futures {
		cmd := []byte(fmt.Sprintf("record\x00%d", i))
		check(t, expected.Apply(uint64(i+1), cmd))
		futures[i] = a.ProposeAsync(ctx, cmd)
		cmd[0] = '!'
	}
	for i, ch := range futures {
		r := <-ch
		if r.Err != nil || r.LSN != uint64(i+1) {
			t.Fatal("proposal", i, r)
		}
	}
	want, _, _ := expected.state()
	if got, err := a.Read(ctx, func() ([]byte, error) { return primary.data, nil }); err != nil || !bytes.Equal(got, want) {
		t.Fatal("read", len(got), err)
	}
	if got, err := a.Read(ctx, func() ([]byte, error) { panic(nil) }); !errors.Is(err, ErrFSM) || got != nil {
		t.Fatal("read panic not surfaced", err)
	}
	if got, err := a.Read(ctx, func() ([]byte, error) { time.Sleep(560 * time.Millisecond); return primary.data, nil }); !errors.Is(err, ErrNoLease) || got != nil {
		t.Fatal("expired lease returned data", err)
	}
	eventually(t, a, func(s Status) bool { return s.Readable })
	check(t, a.Checkpoint(ctx))
	if v, err := a.Propose(ctx, []byte("tail")); err != nil || v != batch+1 {
		t.Fatal(v, err)
	}
	o.NodeID = "candidate-b"
	o.AutoElection = true
	follower := &journal{}
	b := openTest(t, o, follower)
	check(t, b.CatchUp(ctx))
	eventually(t, b, func(s Status) bool { return !s.Leader && s.AppliedLSN == batch+1 })
	got, _, restored := follower.state()
	expectedData, _, _ := primary.state()
	if restored != batch || !bytes.Equal(got, expectedData) {
		t.Fatal("checkpoint and tail diverged", restored, len(got), len(expectedData))
	}
	if _, err := b.Propose(ctx, []byte("forbidden")); !errors.Is(err, ErrNotLeader) {
		t.Fatal(err)
	}
	called := false
	if v, err := b.Read(ctx, func() ([]byte, error) { called = true; return []byte("stale"), nil }); !errors.Is(err, ErrNotLeader) || called || v != nil {
		t.Fatal(err)
	}
	check(t, a.Close())
	if _, err := a.Status(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	s := eventually(t, b, func(s Status) bool { return s.Leader && s.Readable && s.AppliedLSN == batch+1 })
	if v := <-b.ProposeInTermAsync(ctx, Term{s.ConfigEpoch, s.Slot - 1}, []byte("stale")); !errors.Is(v.Err, ErrConflict) {
		t.Fatal(v)
	}
	if v := <-b.ProposeInTermAsync(ctx, Term{s.ConfigEpoch, s.Slot}, []byte("after takeover")); v.Err != nil || v.LSN != batch+2 {
		t.Fatal(v)
	}
	if got, err := b.ReadTerm(ctx); err != nil || got != (Term{s.ConfigEpoch, s.Slot}) || got == first {
		t.Fatal("takeover did not advance the lease term", got, err)
	}
	check(t, b.StepDown(ctx))
	if _, err := b.ReadTerm(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatal("retained lease after step-down", err)
	}
	if _, err := b.Propose(ctx, []byte("old writer")); !errors.Is(err, ErrNotLeader) {
		t.Fatal(err)
	}
	check(t, b.Close())
	o.AutoElection = false
	o.NodeID = "candidate-c"
	fresh := &journal{}
	c := openTest(t, o, fresh)
	check(t, c.Campaign(ctx))
	got, lsn, _ := fresh.state()
	want, _, _ = follower.state()
	if lsn != batch+2 || !bytes.Equal(got, want) {
		t.Fatal("takeover lost committed records", lsn)
	}
}

type pausedJournal struct {
	journal
	entered, resume chan struct{}
}

func (f *pausedJournal) Apply(lsn uint64, command []byte) error {
	if lsn == 1 {
		close(f.entered)
		<-f.resume
	}
	return f.journal.Apply(lsn, command)
}

func TestOneboxCancellationAndClose(t *testing.T) {
	f := &pausedJournal{entered: make(chan struct{}), resume: make(chan struct{})}
	g := openTest(t, endpoints(t, "sdk-drain"), f)
	release := sync.Once{}
	resume := func() { release.Do(func() { close(f.resume) }) }
	defer resume()
	ctx := context.Background()
	check(t, g.Bootstrap(ctx))
	check(t, g.Campaign(ctx))
	sent, cancelSent := context.WithCancel(ctx)
	defer cancelSent()
	first := g.ProposeAsync(sent, []byte("already committed"))
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Apply never entered")
	}
	if g.window.Load() != nil {
		t.Fatal("lease still published while FSM apply is paused")
	}
	cancelSent()
	queued, cancelQueued := context.WithCancel(ctx)
	second := g.ProposeAsync(queued, []byte("still queued"))
	cancelQueued()
	third := g.ProposeAsync(ctx, []byte("drain before close"))
	closed := make(chan error, 2)
	for i := 0; i < cap(closed); i++ {
		go func() { closed <- g.Close() }()
	}
	// Close must stop admission before waiting for the blocked callback.
	deadline := time.Now().Add(2 * time.Second)
	for {
		g.mu.RLock()
		stopped := g.closed
		g.mu.RUnlock()
		if stopped {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close never stopped admission")
		}
		time.Sleep(time.Millisecond)
	}
	if r := <-g.ProposeAsync(ctx, []byte("late")); !errors.Is(r.Err, ErrClosed) {
		t.Fatal(r)
	}
	resume()
	for i := 0; i < cap(closed); i++ {
		check(t, <-closed)
	}
	if r := <-first; r.Err != nil || r.LSN != 1 {
		t.Fatal(r)
	}
	if r := <-second; !errors.Is(r.Err, context.Canceled) {
		t.Fatal(r)
	}
	if r := <-third; r.Err != nil || r.LSN != 2 || g.pending.Load() != 0 {
		t.Fatal(r)
	}
}

func TestOneboxApplyFailure(t *testing.T) {
	o := endpoints(t, "sdk-apply-error")
	ctx := context.Background()
	a := openTest(t, o, &journal{failApply: true})
	check(t, a.Bootstrap(ctx))
	check(t, a.Campaign(ctx))
	if _, err := a.Propose(ctx, []byte("durable")); !errors.Is(err, ErrFSM) {
		t.Fatal("apply failure not surfaced", err)
	}
	if s, err := a.Status(ctx); err != nil || s.Leader || s.Readable || s.AppliedLSN != 0 {
		t.Fatal(s, err)
	}
	if _, err := a.ReadTerm(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatal("retained lease after Apply failure", err)
	}
	check(t, a.Close())
	o.NodeID = "another"
	recovered := &journal{}
	b := openTest(t, o, recovered)
	check(t, b.Campaign(ctx))
	data, lsn, _ := recovered.state()
	if lsn != 1 || !bytes.HasSuffix(data, []byte("durable")) {
		t.Fatal(lsn, data)
	}
}

func TestOneboxQuorum(t *testing.T) {
	o := endpoints(t, "sdk-voters")
	root := os.Getenv("FSTORE_FHA_TEST_DIR")
	if root == "" {
		t.Fatal("missing onebox control directory")
	}
	phase := func(name string) {
		check(t, os.WriteFile(filepath.Join(root, name), nil, 0600))
		until := time.Now().Add(12 * time.Second)
		for time.Now().Before(until) {
			if _, err := os.Stat(filepath.Join(root, name+".done")); err == nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("onebox fault step timed out", name)
	}
	ctx := context.Background()
	a := openTest(t, o, &journal{})
	check(t, a.Bootstrap(ctx))
	check(t, a.Campaign(ctx))
	phase("stop-two")
	if v, err := a.Propose(ctx, []byte("quorum")); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	phase("stop-three")
	if _, err := a.Propose(ctx, []byte("no quorum")); err == nil {
		t.Fatal("accepted minority write")
	}
	if s, err := a.Status(ctx); err != nil || s.Leader || s.Readable {
		t.Fatal("minority still serving", s, err)
	}
	if _, err := a.ReadTerm(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatal("retained lease after quorum loss", err)
	}
	check(t, a.Close())
	o.NodeID = "alternate"
	o.AutoElection = true
	recovered := &journal{}
	b := openTest(t, o, recovered)
	// Stay in a minority beyond the failure detector and election jitter.
	// Lack of progress may trigger an attempt but never grants leadership.
	until := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(until) {
		s, err := b.Status(ctx)
		if err != nil || s.Leader || s.Readable {
			t.Fatal("minority elected an application leader", s, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	s, err := b.Status(ctx)
	if err != nil || s.MaintenanceError == nil || s.Leader || s.Readable {
		t.Fatal("minority not reported as unavailable", s, err)
	}
	phase("restart")
	eventually(t, b, func(s Status) bool { return s.Leader && s.Readable && s.MaintenanceError == nil })
	got, lsn, _ := recovered.state()
	if lsn < 1 || !bytes.HasPrefix(got, []byte("\x00\x00\x00\x06quorum")) {
		t.Fatal("missing acknowledged command", got)
	}
}

// Model an inspection whose reply was ready before the caller was scheduled.
// A positive but stale Status must never authorize data from that old term.
func TestReadTermRevalidatesOrderedReply(t *testing.T) {
	for _, renewed := range []bool{false, true} {
		g := &Group{queue: make(chan request, 1)}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		go func(publish bool) {
			select {
			case r := <-g.queue:
				if publish {
					now := bootTimeNS()
					g.window.Store(&leaseWindow{Term{4, 7}, now, now + int64(time.Second)})
				}
				g.finish(r, Result{status: Status{Leader: true, Readable: true, ConfigEpoch: 4, Slot: 6}})
			case <-ctx.Done():
			}
		}(renewed)
		got, err := g.ReadTerm(ctx)
		cancel()
		if renewed {
			if err != nil || got != (Term{4, 7}) {
				t.Fatal("failed to check live term", got, err)
			}
		} else if !errors.Is(err, ErrNoLease) {
			t.Fatal("accepted a stale positive Status", got, err)
		}
	}
}

type streamingJournal struct {
	journal
	restoreBuf bytes.Buffer
}

func (s *streamingJournal) SnapshotTo(lsn uint64, write func(chunk []byte) error) error {
	data, err := s.Snapshot(lsn)
	if err != nil {
		return err
	}
	const step = 4096
	for off := 0; off < len(data); off += step {
		end := off + step
		if end > len(data) {
			end = len(data)
		}
		if err := write(data[off:end]); err != nil {
			return err
		}
	}
	return nil
}
func (s *streamingJournal) RestoreBegin(lsn uint64, _ uint64) error {
	s.restoreBuf.Reset()
	return nil
}
func (s *streamingJournal) RestoreChunk(_ uint64, chunk []byte) error {
	_, err := s.restoreBuf.Write(chunk)
	return err
}
func (s *streamingJournal) RestoreEnd(lsn uint64) error {
	return s.Restore(lsn, bytes.Clone(s.restoreBuf.Bytes()))
}

func TestWorkerPoolMultiplexingAndMembers(t *testing.T) {
	pool := NewWorkerPool(2)
	defer pool.Close()
	if pool.Size() != 2 {
		t.Fatalf("expected pool size 2, got %d", pool.Size())
	}
	voters := [5]string{"127.0.0.1:6101", "127.0.0.1:6102", "127.0.0.1:6103", "127.0.0.1:6104", "127.0.0.1:6105"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Multiplex 12 independent FHA groups onto just 2 OS-pinned worker threads.
	groups := make([]*Group, 0, 12)
	for i := 0; i < 12; i++ {
		var fsm FSM
		if i%2 == 0 {
			fsm = &streamingJournal{}
		} else {
			fsm = &journal{}
		}
		g, err := Open(Options{
			ShardID: uint32(100 + i),
			Group:   fmt.Sprintf("pooled-group-%d", i),
			NodeID:  fmt.Sprintf("node-%d", i),
			Voters:  voters,
			Pool:    pool,
		}, fsm)
		if err != nil {
			t.Fatalf("open group %d on worker pool: %v", i, err)
		}
		groups = append(groups, g)
	}
	defer func() {
		for _, g := range groups {
			_ = g.Close()
		}
	}()

	for i, g := range groups {
		gotVoters, err := g.Members(ctx)
		if err != nil {
			t.Fatalf("group %d Members: %v", i, err)
		}
		if gotVoters != voters {
			t.Fatalf("group %d voters mismatch: got %v want %v", i, gotVoters, voters)
		}
		if err := g.RefreshTopology(ctx); err != nil {
			t.Fatalf("group %d standalone RefreshTopology should be no-op, got %v", i, err)
		}
		// Invalid ChangeMember (missing ChangeID) must return ErrInvalid.
		if err := g.ChangeMember(ctx, MemberChange{NewVoters: voters}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("group %d expected ErrInvalid for empty ChangeID, got %v", i, err)
		}
	}
}
