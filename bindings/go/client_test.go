package fstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestOptions(t *testing.T) {
	for _, o := range []Options{{}, {Master: "a", Pool: "b", MaxPending: -1}, {Master: "a", Pool: "b", Timeout: -time.Second}} {
		if c, e := Open(o); e == nil {
			c.Close()
			t.Fatal("invalid options accepted")
		}
	}
}
func TestOwnerAndCancellation(t *testing.T) {
	c, e := Open(Options{Master: "127.0.0.1:1", Pool: "logs", MaxPending: 4, Timeout: 20 * time.Millisecond})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e = c.Do(ctx, Request{Op: Get}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := c.Do(context.Background(), Request{Op: BlobReadChunk, Length: 9 * 1024 * 1024})
			var native *Error
			if !errors.As(e, &native) || native.Category != Invalid {
				t.Errorf("unexpected error %v", e)
			}
		}()
	}
	wg.Wait()
	wg.Add(2)
	go func() { defer wg.Done(); c.Close() }()
	go func() { defer wg.Done(); c.Close() }()
	wg.Wait()
	if _, e = c.Do(context.Background(), Request{Op: Get}); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
func TestClonePreservesEmptyRoute(t *testing.T) {
	value := false
	r := Request{Route: []byte{}, Key: []byte{0, 255}, Compares: []Compare{{Key: []byte("k"), Exists: &value}}, Mutations: []Mutation{{Key: []byte("m"), Value: []byte("v")}}}
	q := cloneRequest(r)
	r.Key[0] = 1
	*r.Compares[0].Exists = true
	r.Mutations[0].Value[0] = 'x'
	if q.Route == nil || q.Key[0] != 0 || *q.Compares[0].Exists || string(q.Mutations[0].Value) != "v" {
		t.Fatal("request retains caller memory or loses empty route")
	}
}
