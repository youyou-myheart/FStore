package fstore

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Group fixes the address namespace and Shard for a collection/catalog.
// Same key bytes in different groups are different keys, even on the same Shard.
type Group struct {
	client *Client
	route  []byte
}

func (c *Client) Group(route []byte) *Group { return &Group{c, append([]byte{}, route...)} }
func (g *Group) Do(ctx context.Context, r Request) (Result, error) {
	r.Route = g.route
	return g.client.Do(ctx, r)
}
func (g *Group) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	v, e := g.Do(ctx, Request{Op: Get, Key: key})
	return v.Value, v.Found, e
}
func (g *Group) Write(ctx context.Context, requestID string, mutations []Mutation) (uint64, error) {
	v, e := g.Do(ctx, Request{Op: Write, RequestID: requestID, Mutations: mutations})
	return v.LSN, e
}
func (g *Group) ConditionalWrite(ctx context.Context, requestID string, compares []Compare, mutations []Mutation, lease *Lease) (Result, error) {
	return g.Do(ctx, Request{Op: ConditionalWrite, RequestID: requestID, Compares: compares, Mutations: mutations, LeaseGuard: lease})
}
func (g *Group) Shard(ctx context.Context) (uint32, error) {
	v, e := g.client.Do(ctx, Request{Op: ShardFor, Key: g.route})
	return v.ShardID, e
}

type ScanOptions struct {
	Prefix, Start, End, Cursor []byte
	Limit                      uint32
	Reverse                    bool
}

func (g *Group) Scan(ctx context.Context, o ScanOptions) (Result, error) {
	return g.Do(ctx, Request{Op: Scan, Key: o.Prefix, Start: o.Start, End: o.End, Cursor: o.Cursor, Limit: o.Limit, Reverse: o.Reverse})
}

// ScanAll rejects concurrent group mutation instead of returning a mixed
// multi-page view. On CONFLICT, discard the partial result and restart.
func (g *Group) ScanAll(ctx context.Context, o ScanOptions) ([]Entry, error) {
	var rows []Entry
	for {
		page, e := g.Scan(ctx, o)
		if e != nil {
			return nil, e
		}
		rows = append(rows, page.Entries...)
		if !page.More {
			return rows, nil
		}
		o.Cursor = page.Cursor
	}
}
func (g *Group) Watch(ctx context.Context, prefix []byte, from uint64, limit, waitMS uint32) (Result, error) {
	return g.Do(ctx, Request{Op: Watch, Key: prefix, Revision: from, Limit: limit, WaitMs: waitMS})
}
func (g *Group) GrantLease(ctx context.Context, session, requestID string, ttl time.Duration) (Lease, error) {
	shard, e := g.Shard(ctx)
	if e != nil {
		return Lease{}, e
	}
	ms, e := timeoutMS(ttl, 1000)
	if e != nil {
		return Lease{}, e
	}
	v, e := g.client.Do(ctx, Request{Op: GrantLease, ShardID: shard, Session: session, RequestID: requestID, TTLms: ms})
	return Lease{shard, v.LeaseID, v.Generation, session, v.Remaining}, e
}
func (c *Client) KeepAlive(ctx context.Context, l Lease) (Lease, error) {
	v, e := c.Do(ctx, Request{Op: KeepAlive, ShardID: l.ShardID, LeaseID: l.ID, Generation: l.Generation, Session: l.Session})
	l.Remaining = v.Remaining
	return l, e
}
func (c *Client) RevokeLease(ctx context.Context, l Lease) error {
	_, e := c.Do(ctx, Request{Op: RevokeLease, ShardID: l.ShardID, LeaseID: l.ID, Generation: l.Generation, Session: l.Session})
	return e
}

type BlobWriter struct {
	client *Client
	mu     sync.Mutex
	handle uint64
	seq    uint64
}

func (c *Client) CreateBlob(ctx context.Context, name, requestID string) (*BlobWriter, error) {
	v, e := c.Do(ctx, Request{Op: BlobCreate, Key: []byte(name), RequestID: requestID})
	if e != nil {
		return nil, e
	}
	return &BlobWriter{client: c, handle: v.Writer, seq: v.SeqID}, nil
}
func (w *BlobWriter) SeqID() uint64 { return w.seq }

// Append accepts one record <= the configured Chunk size (and <=8 MiB).
// It returns the Blob's current length. Metadata publication belongs to the
// caller's CAS transaction; a successful append alone does not publish a WAL head.
func (w *BlobWriter) Append(ctx context.Context, data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.handle == 0 {
		return 0, errors.New("writer released")
	}
	v, e := w.client.Do(ctx, Request{Op: BlobAppend, Writer: w.handle, Value: data})
	return v.Length, e
}

// Close freezes the current Chunk; FinalizeBlob persists the whole Blob length.
func (w *BlobWriter) Close(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.handle == 0 {
		return errors.New("writer released")
	}
	_, e := w.client.Do(ctx, Request{Op: BlobClose, Writer: w.handle})
	return e
}

// Release discards a local writer without network I/O (simulates abandoning an
// active WAL segment). A canceled in-flight append may return BUSY until drained.
func (w *BlobWriter) Release(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.handle == 0 {
		return nil
	}
	_, e := w.client.Do(ctx, Request{Op: BlobRelease, Writer: w.handle})
	if e == nil {
		w.handle = 0
	}
	return e
}
func (c *Client) FinalizeBlob(ctx context.Context, seq uint64) (Result, error) {
	return c.Do(ctx, Request{Op: BlobFinalize, SeqID: seq})
}
func (c *Client) DeleteBlob(ctx context.Context, seq uint64) (Result, error) {
	return c.Do(ctx, Request{Op: BlobDelete, SeqID: seq})
}
func (c *Client) BlobDeletion(ctx context.Context, seq uint64) (Result, error) {
	return c.Do(ctx, Request{Op: BlobDeletion, SeqID: seq})
}
func (c *Client) ListBlobChunks(ctx context.Context, seq uint64) ([]Entry, error) {
	var rows []Entry
	req := Request{Op: BlobChunks, SeqID: seq, Limit: 256}
	for {
		v, e := c.Do(ctx, req)
		if e != nil {
			return nil, e
		}
		rows = append(rows, v.Entries...)
		if !v.More {
			return rows, nil
		}
		req.HasAfter = true
		req.Offset = v.NextAfter
	}
}
func (c *Client) ReadChunk(ctx context.Context, id []byte, offset, length uint64) ([]byte, error) {
	v, e := c.Do(ctx, Request{Op: BlobReadChunk, Key: id, Offset: offset, Length: length})
	return v.Value, e
}

// NextSegment recovers/finalizes the abandoned segment before allocating a new
// Blob. The caller must first acquire/fence its ownership via a guarded CAS,
// then atomically publish the new segment ID and WAL head in that route group.
func (c *Client) NextSegment(ctx context.Context, previous uint64, name, requestID string) (*BlobWriter, Result, error) {
	var old Result
	var e error
	if previous != 0 {
		old, e = c.FinalizeBlob(ctx, previous)
		if e != nil {
			return nil, old, e
		}
	}
	w, e := c.CreateBlob(ctx, name, requestID)
	return w, old, e
}

// Refresh reloads Pool and Shard topology before retrying an ambiguous write.
func (c *Client) Refresh(ctx context.Context) error {
	_, e := c.Do(ctx, Request{Op: Refresh})
	return e
}
