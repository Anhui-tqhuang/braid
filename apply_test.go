package braid

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Anhui-tqhuang/eddy"
)

var (
	netA  = Node{Kind: "net", Name: "n", Spec: spec(`{"cidr":"10.0.0.0/16"}`)}
	vmA   = Node{Kind: "vm", Name: "a", Spec: spec(`{"size": 1, "image": "x"}`), Refs: map[string]NodeKey{"network": netA.Key()}}
	diskA = Node{Kind: "disk", Name: "d"}
	attA  = Edge{Kind: "attach", From: vmA.Key(), To: diskA.Key()}
	fullA = Desired{Nodes: []Node{netA, vmA, diskA}, Edges: []Edge{attA}}
)

func TestApply_newInstance_storesDesiredAndEnqueuesPlanner(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))

	gen, err := b.Apply(ctx, b.db, "i1", fullA)
	if err != nil {
		t.Fatal(err)
	}
	if gen != 1 {
		t.Fatalf("generation = %d, want 1", gen)
	}
	s := get(t, b, "i1")
	if s.Phase != PhaseWaiting || s.Generation != 1 || s.ObservedGeneration != 0 {
		t.Fatalf("state = %+v", s)
	}
	if len(s.Nodes) != 3 || len(s.Edges) != 1 {
		t.Fatalf("nodes %d, edges %d; want 3 and 1", len(s.Nodes), len(s.Edges))
	}
	vm := nodeStatus(t, s, vmA.Key())
	if vm.State != StatePending || vm.Removed || vm.Shared {
		t.Fatalf("vm = %+v", vm)
	}
	if string(nodeStatus(t, s, diskA.Key()).Spec) != "null" {
		t.Fatal("a node without a spec should store null")
	}
	if ed := s.Edges[0]; ed.Kind != "attach" || ed.From != vmA.Key() || ed.To != diskA.Key() {
		t.Fatalf("edge = %+v", ed)
	}
	if n := jobCount(t, b, "args->>'kind' = 'braid.instance' AND args->>'id' = 'i1'"); n != 1 {
		t.Fatalf("planner jobs = %d, want 1", n)
	}
}

func TestApply_again_bumpsGenerationAndMarksDropped(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	// Pretend the drivers finished.
	if _, err := b.db.Exec(ctx, "UPDATE braid_node SET state = 'ready', applied_hash = braid_node_hash(id)"); err != nil {
		t.Fatal(err)
	}
	vmB := vmA
	vmB.Spec = spec(`{"image":"x","size":1}`) // same JSON, other key order
	gen, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vmB}})
	if err != nil {
		t.Fatal(err)
	}
	if gen != 2 {
		t.Fatalf("generation = %d, want 2", gen)
	}
	s := get(t, b, "i1")
	if vm := nodeStatus(t, s, vmA.Key()); vm.State != StateReady || vm.Removed {
		t.Fatalf("vm with an equivalent spec changed: %+v", vm)
	}
	if !nodeStatus(t, s, diskA.Key()).Removed || !s.Edges[0].Removed {
		t.Fatalf("dropped disk and edge are not marked removed: %+v", s)
	}

	vmB.Spec = spec(`{"image":"y","size":1}`)
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vmB, diskA}}); err != nil {
		t.Fatal(err)
	}
	s = get(t, b, "i1")
	if vm := nodeStatus(t, s, vmA.Key()); vm.State != StatePending {
		t.Fatalf("vm with a new spec = %+v, want pending", vm)
	}
	if nodeStatus(t, s, diskA.Key()).Removed {
		t.Fatal("disk declared again is still marked removed")
	}
}

func TestApply_retriesFailedElements(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	if _, err := b.db.Exec(ctx, "UPDATE braid_node SET state = 'failed'"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.db.Exec(ctx, "UPDATE braid_edge SET state = 'failed'"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	s := get(t, b, "i1")
	for _, n := range s.Nodes {
		if n.State != StatePending {
			t.Errorf("node %s = %s, want pending", n.Key, n.State)
		}
	}
	if s.Edges[0].State != StatePending {
		t.Errorf("edge = %s, want pending", s.Edges[0].State)
	}
}

func TestApply_rejected_writesNothing(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	tests := []struct {
		name    string
		apply   func() error
		wantErr error
	}{
		{"invalid", func() error {
			_, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{{Kind: "nope", Name: "x"}}})
			return err
		}, ErrInvalid},
		{"empty_instance", func() error {
			_, err := b.Apply(ctx, b.db, "", fullA)
			return err
		}, ErrInvalid},
		{"instance_too_long", func() error {
			_, err := b.Apply(ctx, b.db, strings.Repeat("x", MaxInstanceLen+1), fullA)
			return err
		}, ErrInvalid},
		{"caller_rolls_back", func() error {
			err := b.db.InTx(ctx, func(tx *eddy.Tx) error {
				if _, err := b.Apply(ctx, tx, "i1", fullA); err != nil {
					return err
				}
				return errRollback
			})
			return err
		}, errRollback},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.apply(); !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if _, err := b.Get(ctx, b.db, "i1"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Get after a rejected Apply: %v, want ErrNotFound", err)
			}
			if n := jobCount(t, b, "true"); n != 0 {
				t.Fatalf("%d jobs left behind", n)
			}
		})
	}
}

var errRollback = errors.New("roll back")

func TestApply_sharedNodes(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	disk := Node{Kind: "disk", Name: "shared-d", Spec: spec(`{"gb":10}`), Shared: true}
	att := Edge{Kind: "attach", From: vmA.Key(), To: disk.Key()}
	d := Desired{Nodes: []Node{netA, vmA, disk}, Edges: []Edge{att}}

	if _, err := b.Apply(ctx, b.db, "i1", d); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i2", d); err != nil {
		t.Fatalf("second instance using the same shared node: %v", err)
	}
	for _, inst := range []string{"i1", "i2"} {
		if n := nodeStatus(t, get(t, b, inst), disk.Key()); !n.Shared {
			t.Fatalf("%s: disk is not reported shared: %+v", inst, n)
		}
	}
	var rows int
	if err := b.db.QueryRow(ctx, "SELECT count(*) FROM braid_node WHERE kind = 'disk'").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("shared disk stored %d times, want once", rows)
	}

	other := disk
	other.Spec = spec(`{"gb":20}`)
	_, err := b.Apply(ctx, b.db, "i3", Desired{Nodes: []Node{other}})
	if !errors.Is(err, ErrSharedConflict) {
		t.Fatalf("conflicting spec: err = %v, want ErrSharedConflict", err)
	}
	if _, err := b.Get(ctx, b.db, "i3"); !errors.Is(err, ErrNotFound) {
		t.Fatal("a rejected Apply left its instance behind")
	}

	if err := b.ReleaseShared(ctx, b.db, disk.Key()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i3", Desired{Nodes: []Node{disk}}); !errors.Is(err, ErrSharedReleased) {
		t.Fatalf("released node: err = %v, want ErrSharedReleased", err)
	}
	if err := b.ReleaseShared(ctx, b.db, NodeKey{Kind: "disk", Name: "nope"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("release unknown: err = %v, want ErrNotFound", err)
	}

	// i1 stops using the disk: the use is kept until the planner drops it.
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vmA}}); err != nil {
		t.Fatal(err)
	}
	if n := nodeStatus(t, get(t, b, "i1"), disk.Key()); !n.Removed {
		t.Fatalf("unused shared disk = %+v, want removed from i1", n)
	}
}

func TestDelete(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	if err := b.Delete(ctx, b.db, "i1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete unknown: err = %v, want ErrNotFound", err)
	}
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatal(err)
	}
	s := get(t, b, "i1")
	if s.Phase != PhaseDeleting || s.Generation != 2 {
		t.Fatalf("state = %+v", s)
	}
	for _, n := range s.Nodes {
		if !n.Removed {
			t.Errorf("node %s not marked removed", n.Key)
		}
	}
	if _, err := b.Apply(ctx, b.db, "i1", fullA); !errors.Is(err, ErrDeleting) {
		t.Fatalf("apply while deleting: err = %v, want ErrDeleting", err)
	}
	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
}

func TestSnapshot_filters(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	for _, inst := range []string{"t1/a", "t1/b", "t2/a"} {
		if _, err := b.Apply(ctx, b.db, inst, fullA); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		name string
		f    Filter
		want []string
	}{
		{"all", Filter{}, []string{"t1/a", "t1/b", "t2/a"}},
		{"prefix", Filter{Prefix: "t1/"}, []string{"t1/a", "t1/b"}},
		{"ids", Filter{Instances: []string{"t2/a", "t1/b", "nope"}}, []string{"t1/b", "t2/a"}},
		{"prefix_with_wildcards_is_literal", Filter{Prefix: "t_"}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			states, err := b.Snapshot(ctx, tt.f)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, s := range states {
				got = append(got, s.Instance)
				if len(s.Nodes) != 3 {
					t.Errorf("%s has %d nodes", s.Instance, len(s.Nodes))
				}
			}
			if len(got) != len(tt.want) {
				t.Fatalf("instances = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("instances = %v, want %v", got, tt.want)
				}
			}
		})
	}
}
