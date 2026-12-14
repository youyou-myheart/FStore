package fha_test

import (
	"context"
	"log"

	"github.com/youyou-myheart/FStore/bindings/go/fha"
)

// A replicated register. Each command replaces the complete value.
// All access runs on the group owner, including reads and snapshots.
type register struct{ value []byte }

func (r *register) Apply(_ uint64, data []byte) error {
	r.value = data
	return nil
}

func (r *register) Snapshot(_ uint64) ([]byte, error) { return r.value, nil }

func (r *register) Restore(_ uint64, data []byte) error {
	r.value = data
	return nil
}

func ExampleOpen() {
	ctx := context.Background()
	state := new(register)
	group, err := fha.Open(fha.Options{
		Group: "example-register", NodeID: "app-1",
		Voters: [5]string{
			"127.0.0.1:8201", "127.0.0.1:8202", "127.0.0.1:8203",
			"127.0.0.1:8204", "127.0.0.1:8205",
		},
	}, state)
	if err != nil {
		log.Print(err)
		return
	}
	defer group.Close()

	// This example starts the designated leader of an already provisioned
	// group. Call group.Bootstrap(ctx) once at initial provisioning only.
	if err := group.Campaign(ctx); err != nil {
		log.Print(err)
		return
	}
	result := <-group.ProposeAsync(ctx, []byte("version-1"))
	if result.Err != nil {
		log.Print(result.Err)
		return
	}
	value, err := group.Read(ctx, func() ([]byte, error) { return state.value, nil })
	if err != nil {
		log.Print(err)
		return
	}
	log.Printf("applied LSN %d, current value %q", result.LSN, value)
}
