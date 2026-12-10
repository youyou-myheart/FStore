// Package fstore connects to Linux FStore via libfstore_c and bRPC (baidu_std).
// Each Client drives asynchronous native operations on one pinned OS thread.
// Calls are safe from multiple goroutines; no Go pointer is retained by C++.
package fstore

/*
#cgo CFLAGS: -I${SRCDIR}/../../src/sdk/c
#cgo LDFLAGS: -lfstore_c
#include "fstore.h"
#include <stdlib.h>
*/
import "C"
import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type Operation uint32

const (
	Get Operation = iota + 1
	Write
	ConditionalWrite
	Scan
	ShardFor
	Shards
	GrantLease
	KeepAlive
	RevokeLease
	BlobCreate
	BlobAppend
	BlobClose
	BlobRelease
	BlobGet
	BlobChunks
	BlobReadChunk
	BlobFreezeChunk
	BlobFinalize
	BlobDelete
	BlobDeletion
	Watch
	Refresh
)
const (
	Invalid    = 1
	Transport  = 2
	Remote     = 3
	ChunkError = 4
	Busy       = 5
	Internal   = 6
)

// Error preserves the native error domain/code. A transport error on mutation
// is ambiguous: retry a CAS with its original request ID and identical payload.
type Error struct {
	Category, Code int
	Message        string
}

func (e *Error) Error() string {
	return fmt.Sprintf("fstore (%d/%d): %s", e.Category, e.Code, e.Message)
}

var ErrClosed = errors.New("fstore client is closed")

func nativeError(e *C.fstore_error) error {
	if e.category == 0 {
		return nil
	}
	return &Error{int(e.category), int(e.code), C.GoString(&e.message[0])}
}

type Options struct {
	Master, Pool            string
	ConnectTimeout, Timeout time.Duration
	MaxPending              int
}
type Mutation struct {
	Key, Value []byte
	Delete     bool
}
type Compare struct {
	Key          []byte
	Exists       *bool
	Value        []byte
	CompareValue bool
}
type Lease struct {
	ShardID        uint32
	ID, Generation uint64
	Session        string
	Remaining      time.Duration
}

// Request is the complete ABI surface. Prefer Group/Blob helpers for common
// calls. A non-nil Route (including []byte{}) selects a distinct route group.
// Bounds are inclusive Start, exclusive End; After is exclusive in either direction.
type Request struct {
	Op                                                           Operation
	Route, Key, Value, Start, End, After, Cursor                 []byte
	RequestID, Session                                           string
	Mutations                                                    []Mutation
	Compares                                                     []Compare
	LeaseGuard                                                   *Lease
	SeqID, Writer, Offset, Length, Revision, LeaseID, Generation uint64
	ShardID, Limit, TTLms, WaitMs                                uint32
	Reverse, ExpectedRevision, HasAfter                          bool
}
type Entry struct {
	Key, Value       []byte
	Length, Revision uint64
	Flags            uint32
}
type Result struct {
	Value, Cursor                                                             []byte
	Entries                                                                   []Entry
	LSN, GroupRevision, SeqID, Writer, Length, NextAfter, LeaseID, Generation uint64
	ShardID, FailedCompare                                                    uint32
	Found, Matched, More, Finalized, FreezePending, CleanupComplete           bool
	Remaining                                                                 time.Duration
}
type response struct {
	result Result
	err    error
}
type work struct {
	ctx     context.Context
	request Request
	reply   chan response
	state   *atomic.Uint32 // 0 pending, 1 delivered, 2 caller abandoned
}

func (q work) deliver(r response) bool {
	if q.state.CompareAndSwap(0, 1) {
		q.reply <- r
		return true
	}
	return false
}

type Client struct {
	mu     sync.RWMutex
	ptr    *C.fstore_client
	closed bool
	queue  chan work
	done   chan struct{}
	limit  int
}

func timeoutMS(d time.Duration, fallback int) (uint32, error) {
	if d == 0 {
		return uint32(fallback), nil
	}
	if d < time.Millisecond || d/time.Millisecond > 2147483647 {
		return 0, errors.New("timeout must be 1 ms..INT32_MAX ms")
	}
	return uint32(d / time.Millisecond), nil
}
func Open(o Options) (*Client, error) {
	if o.Master == "" || o.Pool == "" {
		return nil, errors.New("master and pool are required")
	}
	connect, e := timeoutMS(o.ConnectTimeout, 1000)
	if e != nil {
		return nil, e
	}
	timeout, e := timeoutMS(o.Timeout, 5000)
	if e != nil {
		return nil, e
	}
	if o.MaxPending == 0 {
		o.MaxPending = 256
	}
	if o.MaxPending < 1 || o.MaxPending > 65536 {
		return nil, errors.New("MaxPending must be 1..65536")
	}
	c := &Client{queue: make(chan work, o.MaxPending), done: make(chan struct{}), limit: o.MaxPending}
	ready := make(chan error, 1)
	go c.run(o, connect, timeout, ready)
	if e = <-ready; e != nil {
		return nil, e
	}
	return c, nil
}
func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	r := make([]byte, len(b))
	copy(r, b)
	return r
}
func cloneRequest(r Request) Request {
	r.Route = cloneBytes(r.Route)
	r.Key = cloneBytes(r.Key)
	r.Value = cloneBytes(r.Value)
	r.Start = cloneBytes(r.Start)
	r.End = cloneBytes(r.End)
	r.After = cloneBytes(r.After)
	r.Cursor = cloneBytes(r.Cursor)
	mutations := make([]Mutation, len(r.Mutations))
	for i, m := range r.Mutations {
		mutations[i] = Mutation{cloneBytes(m.Key), cloneBytes(m.Value), m.Delete}
	}
	r.Mutations = mutations
	compares := make([]Compare, len(r.Compares))
	for i, v := range r.Compares {
		compares[i] = Compare{Key: cloneBytes(v.Key), Value: cloneBytes(v.Value), CompareValue: v.CompareValue}
		if v.Exists != nil {
			b := *v.Exists
			compares[i].Exists = &b
		}
	}
	r.Compares = compares
	if r.LeaseGuard != nil {
		lease := *r.LeaseGuard
		r.LeaseGuard = &lease
	}
	return r
}

// Do cancels queued operations before submission. Once submitted, cancellation
// stops waiting but cannot roll back a remote mutation. Native work is always
// drained/released by its owner. Do not blindly retry BlobAppend after cancellation.
func (c *Client) Do(ctx context.Context, r Request) (Result, error) {
	if e := ctx.Err(); e != nil {
		return Result{}, e
	}
	if r.Op < Get || r.Op > Refresh || len(r.Mutations)+len(r.Compares) > 4090 {
		return Result{}, &Error{Category: Invalid, Message: "invalid operation or oversized batch"}
	}
	q := work{ctx: ctx, request: cloneRequest(r), reply: make(chan response, 1), state: new(atomic.Uint32)}
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return Result{}, ErrClosed
	}
	select {
	case c.queue <- q:
		C.fstore_wake(c.ptr)
	case <-ctx.Done():
		c.mu.RUnlock()
		return Result{}, ctx.Err()
	}
	c.mu.RUnlock()
	select {
	case v := <-q.reply:
		return v.result, v.err
	case <-ctx.Done():
		if q.state.CompareAndSwap(0, 2) {
			return Result{}, ctx.Err()
		}
		v := <-q.reply
		return v.result, v.err
	}
}

// Close drains in-flight operations and releases all writers on their owner.
// It does not implicitly finalize open Blobs. Safe to call more than once.
func (c *Client) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		close(c.queue)
		C.fstore_wake(c.ptr)
	}
	c.mu.Unlock()
	<-c.done
	return nil
}

// Allocation helpers are used exclusively by the pinned owner goroutine.
type arena struct{ values []unsafe.Pointer }

func (a *arena) bytes(b []byte) C.fstore_bytes {
	if len(b) == 0 {
		return C.fstore_bytes{}
	}
	p := C.CBytes(b)
	a.values = append(a.values, p)
	return C.fstore_bytes{data: p, size: C.size_t(len(b))}
}
func (a *arena) alloc(n uintptr) unsafe.Pointer {
	p := C.malloc(C.size_t(n))
	if p == nil {
		panic("C allocation failed")
	}
	a.values = append(a.values, p)
	return p
}
func (a *arena) free() {
	for _, p := range a.values {
		C.free(p)
	}
}
func submit(c *C.fstore_client, r Request) (uint64, error) {
	var a arena
	defer a.free()
	q := C.fstore_request{version: C.FSTORE_ABI_VERSION, size: C.sizeof_fstore_request, operation: C.uint32_t(r.Op),
		route: a.bytes(r.Route), key: a.bytes(r.Key), value: a.bytes(r.Value), request_id: a.bytes([]byte(r.RequestID)), start: a.bytes(r.Start), end: a.bytes(r.End), after: a.bytes(r.After), cursor: a.bytes(r.Cursor), session: a.bytes([]byte(r.Session)),
		seq_id: C.uint64_t(r.SeqID), writer: C.uint64_t(r.Writer), offset: C.uint64_t(r.Offset), length: C.uint64_t(r.Length), revision: C.uint64_t(r.Revision), lease_id: C.uint64_t(r.LeaseID), generation: C.uint64_t(r.Generation),
		shard_id: C.uint32_t(r.ShardID), limit: C.uint32_t(r.Limit), ttl_ms: C.uint32_t(r.TTLms), wait_ms: C.uint32_t(r.WaitMs)}
	if r.Route != nil {
		q.flags |= C.FSTORE_ROUTE
	}
	if r.Start != nil {
		q.flags |= C.FSTORE_START
	}
	if r.End != nil {
		q.flags |= C.FSTORE_END
	}
	if r.After != nil || r.HasAfter {
		q.flags |= C.FSTORE_AFTER
	}
	if r.Reverse {
		q.flags |= C.FSTORE_REVERSE
	}
	if r.ExpectedRevision {
		q.flags |= C.FSTORE_EXPECT_REVISION
	}
	if r.LeaseGuard != nil {
		l := r.LeaseGuard
		q.flags |= C.FSTORE_LEASE_GUARD
		q.shard_id = C.uint32_t(l.ShardID)
		q.lease_id = C.uint64_t(l.ID)
		q.generation = C.uint64_t(l.Generation)
		q.session = a.bytes([]byte(l.Session))
	}
	if len(r.Mutations) > 0 {
		q.mutation_count = C.size_t(len(r.Mutations))
		q.mutations = (*C.fstore_mutation)(a.alloc(uintptr(len(r.Mutations)) * C.sizeof_fstore_mutation))
		items := unsafe.Slice(q.mutations, len(r.Mutations))
		for i, m := range r.Mutations {
			items[i] = C.fstore_mutation{key: a.bytes(m.Key), value: a.bytes(m.Value)}
			if m.Delete {
				items[i].operation = 1
			}
		}
	}
	if len(r.Compares) > 0 {
		q.compare_count = C.size_t(len(r.Compares))
		q.compares = (*C.fstore_compare)(a.alloc(uintptr(len(r.Compares)) * C.sizeof_fstore_compare))
		items := unsafe.Slice(q.compares, len(r.Compares))
		for i, v := range r.Compares {
			items[i] = C.fstore_compare{key: a.bytes(v.Key), value: a.bytes(v.Value)}
			if v.Exists != nil {
				items[i].flags |= C.FSTORE_COMPARE_EXISTS
				if *v.Exists {
					items[i].exists = 1
				}
			}
			if v.CompareValue {
				items[i].flags |= C.FSTORE_COMPARE_VALUE
			}
		}
	}
	var id C.uint64_t
	var err C.fstore_error
	C.fstore_submit(c, &q, &id, &err)
	return uint64(id), nativeError(&err)
}
func copyBytes(b C.fstore_bytes) []byte { return C.GoBytes(b.data, C.int(b.size)) }
func copyResult(r *C.fstore_result) Result {
	out := Result{Value: copyBytes(r.value), Cursor: copyBytes(r.cursor), LSN: uint64(r.lsn), GroupRevision: uint64(r.group_revision), SeqID: uint64(r.seq_id), Writer: uint64(r.writer), Length: uint64(r.length), NextAfter: uint64(r.next_after), LeaseID: uint64(r.lease_id), Generation: uint64(r.generation), ShardID: uint32(r.shard_id), FailedCompare: uint32(r.failed_compare), Found: r.found != 0, Matched: r.matched != 0, More: r.more != 0, Finalized: r.finalized != 0, FreezePending: r.freeze_pending != 0, CleanupComplete: r.cleanup_complete != 0, Remaining: time.Duration(r.ttl_ms) * time.Millisecond}
	for _, e := range unsafe.Slice(r.entries, int(r.entry_count)) {
		out.Entries = append(out.Entries, Entry{copyBytes(e.key), copyBytes(e.value), uint64(e.length), uint64(e.revision), uint32(e.flags)})
	}
	return out
}
func (c *Client) run(o Options, connect, timeout uint32, ready chan<- error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(c.done)
	var a arena
	opts := C.fstore_options{version: C.FSTORE_ABI_VERSION, size: C.sizeof_fstore_options, master: a.bytes([]byte(o.Master)), pool: a.bytes([]byte(o.Pool)), connect_timeout_ms: C.uint32_t(connect), timeout_ms: C.uint32_t(timeout), max_pending: C.uint32_t(c.limit)}
	var ptr *C.fstore_client
	var err C.fstore_error
	C.fstore_open(&opts, &ptr, &err)
	a.free()
	if e := nativeError(&err); e != nil {
		ready <- e
		return
	}
	c.mu.Lock()
	c.ptr = ptr
	c.mu.Unlock()
	ready <- nil
	pending := map[uint64]work{}
	closing := false
	for {
		for batch := 0; batch < 128 && len(pending) < c.limit && !closing; batch++ {
			var q work
			var ok bool
			if len(pending) == 0 {
				q, ok = <-c.queue
			} else {
				select {
				case q, ok = <-c.queue:
				default:
					batch = 128
					continue
				}
			}
			if !ok {
				closing = true
				break
			}
			if e := q.ctx.Err(); e != nil {
				q.deliver(response{err: e})
				continue
			}
			id, e := submit(ptr, q.request)
			if e != nil {
				q.deliver(response{err: e})
			} else {
				pending[id] = q
			}
		}
		if closing && len(pending) == 0 {
			break
		}
		if len(pending) > 0 {
			var result C.fstore_result
			n := C.fstore_poll(ptr, 1, &result, &err)
			if n < 0 {
				panic(nativeError(&err))
			} // Owner/ABI invariant, not a remote error.
			if n == 1 {
				q := pending[uint64(result.id)]
				answer := response{result: copyResult(&result), err: nativeError(&result.error)}
				C.fstore_release_result(ptr, result.id, &err)
				if e := nativeError(&err); e != nil {
					panic(e)
				}
				delete(pending, uint64(result.id))
				if !q.deliver(answer) && q.request.Op == BlobCreate && answer.err == nil {
					// Creation completed after cancellation. Reclaim its local
					// native handle; its remote Blob remains discoverable by name.
					cleanup := work{ctx: context.Background(), request: Request{Op: BlobRelease, Writer: answer.result.Writer}, reply: make(chan response, 1), state: new(atomic.Uint32)}
					id, e := submit(ptr, cleanup.request)
					if e != nil {
						panic(e)
					}
					pending[id] = cleanup
				}
			}
		}
	}
	c.mu.Lock()
	C.fstore_close(ptr, &err)
	c.ptr = nil
	c.mu.Unlock()
	if e := nativeError(&err); e != nil {
		panic(e)
	}
}
