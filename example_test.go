package braid_test

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anhui-tqhuang/braid"
	"github.com/Anhui-tqhuang/eddy"
)

type driver struct{}

func (driver) Ensure(context.Context, braid.NodeRequest) (braid.Result, error) {
	return braid.Result{}, nil
}
func (driver) Read(_ context.Context, r braid.NodeRequest) (braid.Result, error) { return r.Last, nil }
func (driver) Delete(context.Context, braid.NodeRequest) error                   { return nil }

type attacher struct{}

func (attacher) Ensure(context.Context, braid.EdgeRequest) (braid.Result, error) {
	return braid.Result{}, nil
}
func (attacher) Remove(context.Context, braid.EdgeRequest) error { return nil }

func Example() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://localhost:5432/app")
	if err != nil {
		panic(err)
	}

	reg := braid.NewRegistry()
	for _, err := range []error{
		reg.Node("network", driver{}),
		reg.Node("machine", driver{}, braid.Ref("network", "network")),
		reg.Node("volume", driver{}, braid.Scheduling(eddy.MaxWorkers(4), eddy.Timeout(5*time.Minute))),
		reg.Edge("attached", "machine", "volume", attacher{}),
	} {
		if err != nil {
			panic(err)
		}
	}
	db, err := eddy.Open(ctx, pool)
	if err != nil {
		panic(err)
	}
	if err := braid.Migrate(ctx, pool); err != nil {
		panic(err)
	}
	b, err := braid.New(db, reg)
	if err != nil {
		panic(err)
	}

	// API side.
	network := braid.NodeKey{Kind: "network", Name: "net"}
	machine := braid.NodeKey{Kind: "machine", Name: "web-1"}
	volume := braid.NodeKey{Kind: "volume", Name: "data"}
	if _, err := b.Apply(ctx, db, "acme/web", braid.Desired{
		Nodes: []braid.Node{
			{Kind: network.Kind, Name: network.Name, Spec: json.RawMessage(`{"cidr":"10.0.0.0/16"}`)},
			{Kind: machine.Kind, Name: machine.Name, Spec: json.RawMessage(`{"size":"m"}`),
				Refs: map[string]braid.NodeKey{"network": network}}, // its driver reads r.Inputs["network"]
			{Kind: volume.Kind, Name: volume.Name, Spec: json.RawMessage(`{"gb":100}`)},
		},
		Edges: []braid.Edge{{Kind: "attached", From: machine, To: volume}},
	}); err != nil {
		panic(err)
	}

	// Controller side.
	go func() { _ = db.Run(ctx, b.Options()...) }()

	// Follow the instance until it has converged.
	w, err := b.Watch(ctx, braid.Filter{Instances: []string{"acme/web"}})
	if err != nil {
		panic(err)
	}
	defer w.Close()
	for {
		s, err := w.Next(ctx)
		if err != nil {
			panic(err)
		}
		if s.Caught() {
			fmt.Println(s.Instance, s.Phase)
			return
		}
	}
}
