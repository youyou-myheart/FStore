package fstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestCluster(t *testing.T) {
	address := os.Getenv("FSTORE_TEST_MASTER")
	if address == "" {
		t.Skip("launched by tests/integration/vecdb_onebox.py")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	c, e := Open(Options{Master: address, Pool: "vecdb", Timeout: 2 * time.Second, MaxPending: 64})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	g := c.Group([]byte("collection\x00a"))
	other := c.Group([]byte("collection\x00b"))
	empty := c.Group(nil)
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, e = g.Write(ctx, "binary", []Mutation{{Key: []byte{0, 255}, Value: []byte{255, 0, 2}}, {Key: []byte("empty"), Value: []byte{}}})
	check(e)
	v, found, e := g.Get(ctx, []byte{0, 255})
	check(e)
	if !found || !bytes.Equal(v, []byte{255, 0, 2}) {
		t.Fatal("binary roundtrip")
	}
	_, found, e = other.Get(ctx, []byte{0, 255})
	check(e)
	if found {
		t.Fatal("group leaked")
	}
	_, found, e = empty.Get(ctx, []byte("empty"))
	check(e)
	if found {
		t.Fatal("empty group leaked")
	}
	_, found, e = g.Get(ctx, []byte("empty"))
	check(e)
	if !found {
		t.Fatal("empty value became absent")
	}
	var wg sync.WaitGroup
	answers := make(chan Result, 12)
	errors := make(chan error, 12)
	absent := false
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, e := g.ConditionalWrite(ctx, fmt.Sprintf("claim-%d", i), []Compare{{Key: []byte("owner"), Exists: &absent}}, []Mutation{{Key: []byte("owner"), Value: []byte(fmt.Sprint(i))}, {Key: []byte("receipt"), Value: []byte(fmt.Sprint(i))}}, nil)
			answers <- r
			errors <- e
		}(i)
	}
	wg.Wait()
	close(answers)
	close(errors)
	for e := range errors {
		check(e)
	}
	wins := 0
	for r := range answers {
		if r.Matched {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("CAS won %d times", wins)
	}
	owner, _, e := g.Get(ctx, []byte("owner"))
	check(e)
	receipt, _, e := g.Get(ctx, []byte("receipt"))
	check(e)
	if !bytes.Equal(owner, receipt) {
		t.Fatal("torn atomic batch")
	}
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, e := g.Write(ctx, fmt.Sprintf("row-%d", i), []Mutation{{Key: []byte(fmt.Sprintf("row/%02d", i)), Value: []byte{byte(i)}}})
			if e != nil {
				t.Errorf("parallel write: %v", e)
			}
		}(i)
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	rows, e := g.ScanAll(ctx, ScanOptions{Prefix: []byte("row/"), Start: []byte("row/02"), End: []byte("row/10"), Limit: 3, Reverse: true})
	check(e)
	if len(rows) != 8 || string(rows[0].Key) != "row/09" || string(rows[7].Key) != "row/02" {
		t.Fatalf("ordered scan %v", rows)
	}
	page, e := g.Scan(ctx, ScanOptions{Prefix: []byte("row/"), Limit: 2})
	check(e)
	_, e = g.Write(ctx, "phantom", []Mutation{{Key: []byte("row/99"), Value: []byte("new")}})
	check(e)
	if _, e = g.Scan(ctx, ScanOptions{Prefix: []byte("row/"), Limit: 2, Cursor: page.Cursor}); e == nil {
		t.Fatal("stale cursor accepted")
	}
	lease, e := g.GrantLease(ctx, "session", "grant", 10*time.Second)
	check(e)
	guarded := []Mutation{{Key: []byte("wal/head"), Value: []byte("epoch1/segment1")}, {Key: []byte("wal/receipt"), Value: []byte("committed")}}
	claim, e := g.ConditionalWrite(ctx, "guarded", []Compare{{Key: []byte("wal/head"), Exists: &absent}}, guarded, &lease)
	check(e)
	if !claim.Matched {
		t.Fatal("guarded CAS failed")
	}
	_, e = c.KeepAlive(ctx, lease)
	check(e)
	check(c.RevokeLease(ctx, lease))
	again, e := g.ConditionalWrite(ctx, "guarded", []Compare{{Key: []byte("wal/head"), Exists: &absent}}, guarded, &lease)
	check(e)
	if again.LSN != claim.LSN {
		t.Fatal("replay lost durable receipt")
	}
	if _, e = g.ConditionalWrite(ctx, "revoked", []Compare{{Key: []byte("wal/head"), CompareValue: true, Value: []byte("epoch1/segment1")}}, guarded, &lease); e == nil {
		t.Fatal("revoked lease admitted mutation")
	}
	watch, e := g.Watch(ctx, []byte("row/"), 1, 100, 0)
	check(e)
	if len(watch.Entries) != 13 {
		t.Fatalf("group Watch returned %d events", len(watch.Entries))
	}
	// A canceled pending Watch must not block another request or free native
	// coroutine state on a Go worker thread.
	waiting, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	started := make(chan struct{})
	finished := make(chan error, 1)
	go func() { close(started); _, err := g.Watch(waiting, []byte("never/"), 0, 10, 500); finished <- err }()
	<-started
	_, found, e = g.Get(ctx, []byte("wal/head"))
	check(e)
	if !found {
		t.Fatal("pending Watch blocked or lost Get")
	}
	if err := <-finished; err != context.DeadlineExceeded {
		t.Fatalf("pending Watch cancellation %v", err)
	}
	stop()

	writer, e := c.CreateBlob(ctx, "segment-1", "segment-1-create")
	check(e)
	seq := writer.SeqID()
	first := bytes.Repeat([]byte{1, 0, 255, 2}, 10000)
	second := bytes.Repeat([]byte("tail"), 10000)
	n, e := writer.Append(ctx, first)
	check(e)
	if n != 40000 {
		t.Fatal(n)
	}
	n, e = writer.Append(ctx, second)
	check(e)
	if n != 80000 {
		t.Fatal(n)
	}
	// Simulate losing the owner process: release does not Close/Freeze.
	check(writer.Release(ctx))
	replacement, old, e := c.NextSegment(ctx, seq, "segment-2", "segment-2-create")
	check(e)
	if !old.Finalized || old.Length != 80000 {
		t.Fatalf("recovered length %+v", old)
	}
	chunks, e := c.ListBlobChunks(ctx, seq)
	check(e)
	if len(chunks) != 2 {
		t.Fatalf("chunks %v", chunks)
	}
	observed := map[string]bool{}
	for _, chunk := range chunks {
		if chunk.Flags&1 == 0 || chunk.Length != 40000 {
			t.Fatal("extent missing", chunk)
		}
		if _, e := c.ReadChunk(ctx, chunk.Key, 0, chunk.Length+4096); e == nil {
			t.Fatal("read escaped the published boundary")
		}
		data, e := c.ReadChunk(ctx, chunk.Key, 0, chunk.Length)
		check(e)
		observed[string(data)] = true
	}
	if !observed[string(first)] || !observed[string(second)] {
		t.Fatal("recovered chunk data differs")
	}
	n, e = replacement.Append(ctx, []byte("new-segment"))
	check(e)
	if n != 11 {
		t.Fatal(n)
	}
	check(replacement.Close(ctx))
	check(replacement.Release(ctx))
	shard, e := g.Shard(ctx)
	check(e)
	blobShard := uint32(seq&255) + 1 // v2 sequence stores Shard ID minus one in the low byte.
	manifest := map[string]any{"seq": seq, "shard": shard, "blob_shard": blobShard, "chunk_ids": []string{string(chunks[0].Key), string(chunks[1].Key)}}
	b, _ := json.Marshal(manifest)
	fmt.Println("PHASE READY " + string(b))
	input := bufio.NewScanner(os.Stdin)
	phase := func(expected string) {
		t.Helper()
		if !input.Scan() || input.Text() != expected {
			t.Fatalf("expected phase %s, got %s", expected, input.Text())
		}
	}
	phase("failover")
	deadline := time.Now().Add(20 * time.Second)
	for {
		v, found, e = g.Get(ctx, []byte("wal/head"))
		if e == nil && found && string(v) == "epoch1/segment1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("failover read: %v %v %q", e, found, v)
		}
		time.Sleep(50 * time.Millisecond)
	}
	again, e = g.ConditionalWrite(ctx, "guarded", []Compare{{Key: []byte("wal/head"), Exists: &absent}}, guarded, &lease)
	check(e)
	if again.LSN != claim.LSN {
		t.Fatal("failover lost CAS receipt")
	}
	check(c.Refresh(ctx)) // Refresh the other Shard before its next mutation.
	old, e = c.FinalizeBlob(ctx, seq)
	check(e)
	if old.Length != 80000 || !old.Finalized {
		t.Fatal("failover lost Blob boundary")
	}
	fmt.Println("PHASE FAILOVER")
	phase("delete-offline")
	_, e = c.DeleteBlob(ctx, seq)
	check(e)
	if _, e = c.Do(ctx, Request{Op: BlobGet, SeqID: seq}); e == nil {
		t.Fatal("deleted Blob still visible")
	}
	if _, e = c.ReadChunk(ctx, chunks[0].Key, 0, 1); e == nil {
		t.Fatal("stale Blob chunk still readable through SDK")
	}
	time.Sleep(2 * time.Second)
	deleted, e := c.BlobDeletion(ctx, seq)
	check(e)
	if deleted.CleanupComplete {
		t.Fatal("offline FServer incorrectly acknowledged tombstone")
	}
	fmt.Println("PHASE DELETED")
	phase("gc-restart")
	deadline = time.Now().Add(30 * time.Second)
	for {
		deleted, e = c.BlobDeletion(ctx, seq)
		if e == nil && deleted.CleanupComplete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GC not completed after restart: %v %+v", e, deleted)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, e = c.FinalizeBlob(ctx, seq); e == nil {
		t.Fatal("deleted Blob was resurrected")
	}
	fmt.Println("PHASE GC")
}
