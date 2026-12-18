package braid

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

const (
	netKey    = "net/n"
	vmKey     = "vm/a"
	diskKey   = "disk/d"
	attachKey = "attach vm/a->disk/d"
)

// before fails the test unless a comes before b in calls.
func before(t *testing.T, calls []string, a, b string) {
	t.Helper()
	ia, ib := slices.Index(calls, a), slices.Index(calls, b)
	if ia < 0 || ib < 0 || ia > ib {
		t.Fatalf("want %q before %q in %v", a, b, calls)
	}
}

func TestController_createsInDependencyOrder(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)

	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	s := await(t, watcher, "i1", caught)
	calls := w.drain()
	before(t, calls, "ensure "+netKey, "ensure "+vmKey)
	before(t, calls, "ensure "+vmKey, "ensure "+attachKey)
	before(t, calls, "ensure "+diskKey, "ensure "+attachKey)

	in := w.inputsOf(vmKey)["network"]
	if in.Key != netA.Key() || outputID(t, in.Outputs) != netKey {
		t.Fatalf("vm input network = %+v, want net's outputs", in)
	}
	ein := w.inputsOf(attachKey)
	if outputID(t, ein[RoleFrom].Outputs) != vmKey || outputID(t, ein[RoleTo].Outputs) != diskKey {
		t.Fatalf("edge inputs = %+v, want its two nodes", ein)
	}
	vm := nodeStatus(t, s, vmA.Key())
	if vm.State != StateReady || outputID(t, vm.Result.Outputs) != vmKey || vm.Error != "" {
		t.Fatalf("vm = %+v", vm)
	}
	if vm.Refs["network"] != netA.Key() {
		t.Fatalf("vm refs = %v", vm.Refs)
	}
	if s.Edges[0].State != StateReady {
		t.Fatalf("edge = %+v", s.Edges[0])
	}
}

func TestController_updatesAndRemoves(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)
	w.drain()

	// Change only the vm: the vm is ensured again, and then its edge,
	// because the vm's outputs changed.
	vm2 := vmA
	vm2.Spec = spec(`{"size":2}`)
	gen, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vm2, diskA}, Edges: []Edge{attA}})
	if err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && s.ObservedGeneration == gen })
	if calls := w.drain(); !slices.Equal(calls, []string{"ensure " + vmKey, "ensure " + attachKey}) {
		t.Fatalf("calls after changing the vm = %v", calls)
	}

	// Drop the disk: its edge goes first.
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vm2}}); err != nil {
		t.Fatal(err)
	}
	s := await(t, watcher, "i1", func(s State) bool { return s.Caught() && len(s.Edges) == 0 && len(s.Nodes) == 2 })
	calls := w.drain()
	before(t, calls, "remove "+attachKey, "delete "+diskKey)
	if w.has(diskKey) || w.has(attachKey) {
		t.Fatal("dropped elements still exist")
	}
	if s.Phase != PhaseReady {
		t.Fatalf("phase = %s", s.Phase)
	}
}

func TestController_deleteInReverseOrder(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)
	w.drain()

	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Phase == PhaseDeleted })
	calls := w.drain()
	before(t, calls, "remove "+attachKey, "delete "+vmKey)
	before(t, calls, "remove "+attachKey, "delete "+diskKey)
	before(t, calls, "delete "+vmKey, "delete "+netKey)
	if _, err := b.Get(ctx, b.db, "i1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete: %v", err)
	}
	var left int
	if err := b.db.QueryRow(ctx, "SELECT (SELECT count(*) FROM braid_node) + (SELECT count(*) FROM braid_edge)").Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d element rows left", left)
	}
}

func TestController_permanentFailureDegradesUntilNextApply(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	w.failWith(vmKey, Permanent(errors.New("quota exceeded")), true)

	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	s := await(t, watcher, "i1", func(s State) bool { return s.Phase == PhaseDegraded })
	vm := nodeStatus(t, s, vmA.Key())
	if vm.State != StateFailed || vm.Error == "" {
		t.Fatalf("vm = %+v", vm)
	}
	if s.Edges[0].State == StateReady {
		t.Fatal("edge of a failed node was ensured")
	}

	w.heal(vmKey)
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	s = await(t, watcher, "i1", caught)
	if vm := nodeStatus(t, s, vmA.Key()); vm.Error != "" {
		t.Fatalf("error not cleared: %+v", vm)
	}
}

func TestController_pendingIsNotAFailure(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	w.pendFor(netKey, 3)

	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA}}); err != nil {
		t.Fatal(err)
	}
	progress := await(t, watcher, "i1", func(s State) bool {
		return string(nodeStatus(t, s, netA.Key()).Result.Status) == `{"left": 0}`
	})
	if n := nodeStatus(t, progress, netA.Key()); n.State != StateEnsuring || n.Error != "" {
		t.Fatalf("net while pending = %+v", n)
	}
	await(t, watcher, "i1", caught)
}

func TestController_driftIsRepaired(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w), WithResync(100*time.Millisecond), WithReadEvery(time.Millisecond))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)

	w.forget(netKey) // someone deleted it behind braid's back
	w.callsUntil(t, "gone "+netKey)
	w.callsUntil(t, "ensure "+netKey)
	if !w.has(netKey) {
		t.Fatal("net was not created again")
	}
}

func TestController_sharedNodeOutlivesItsInstances(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	disk := Node{Kind: "disk", Name: "d", Spec: spec(`{"gb":10}`), Shared: true}
	d := Desired{Nodes: []Node{netA, vmA, disk}, Edges: []Edge{attA}}

	for _, inst := range []string{"i1", "i2"} {
		if _, err := b.Apply(ctx, b.db, inst, d); err != nil {
			t.Fatal(err)
		}
		await(t, watcher, inst, caught)
	}
	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Phase == PhaseDeleted })
	if !w.has(diskKey) {
		t.Fatal("shared disk deleted with the first instance")
	}

	if err := b.ReleaseShared(ctx, b.db, disk.Key()); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, b.db, "i2"); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i2", func(s State) bool { return s.Phase == PhaseDeleted })
	w.callsUntil(t, "delete "+diskKey)
}

func TestController_sharedNodeKeptUntilReleased(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	disk := Node{Kind: "disk", Name: "d", Shared: true}

	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{disk}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)
	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Phase == PhaseDeleted })
	if !w.has(diskKey) {
		t.Fatal("unreleased shared disk was deleted")
	}
	if err := b.ReleaseShared(ctx, b.db, disk.Key()); err != nil {
		t.Fatal(err)
	}
	w.callsUntil(t, "delete "+diskKey)
}

func TestController_referencesChooseInputsAndFollowOutputs(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	netB := Node{Kind: "net", Name: "b", Spec: spec(`{"cidr":"10.1.0.0/16"}`)}
	vm := vmA // references netA
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, netB, vm}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)
	if in := w.inputsOf(vmKey); len(in) != 1 || in["network"].Key != netA.Key() {
		t.Fatalf("vm inputs = %+v, want only net/n", in)
	}
	w.drain()

	// Point the vm at the other network: only the vm changes.
	vm.Refs = map[string]NodeKey{"network": netB.Key()}
	gen, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, netB, vm}})
	if err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && s.ObservedGeneration == gen })
	if calls := w.drain(); !slices.Equal(calls, []string{"ensure " + vmKey}) {
		t.Fatalf("calls after moving the vm = %v", calls)
	}
	if in := w.inputsOf(vmKey)["network"]; in.Key != netB.Key() || outputID(t, in.Outputs) != "net/b" {
		t.Fatalf("vm input network = %+v, want net/b", in)
	}

	// Change the network the vm uses: its outputs change, so the vm,
	// whose own spec did not change, is ensured again after it.
	netB.Spec = spec(`{"cidr":"10.2.0.0/16"}`)
	gen, err = b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, netB, vm}})
	if err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && s.ObservedGeneration == gen })
	if calls := w.drain(); !slices.Equal(calls, []string{"ensure net/b", "ensure " + vmKey}) {
		t.Fatalf("calls after changing net/b = %v", calls)
	}

	// net/n is unused now, so it can go while net/b stays.
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netB, vm}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && len(s.Nodes) == 2 })
	if calls := w.drain(); !slices.Equal(calls, []string{"delete " + netKey}) {
		t.Fatalf("calls after dropping net/n = %v", calls)
	}
}

func TestController_edgeReferences(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	key := Node{Kind: "key", Name: "k", Spec: spec(`{"v":1}`)}
	mount := Edge{Kind: "mount", From: vmA.Key(), To: diskA.Key(), Refs: map[string]NodeKey{"key": key.Key()}}
	const mountKey = "mount vm/a->disk/d"
	d := Desired{Nodes: []Node{netA, vmA, diskA, key}, Edges: []Edge{mount}}

	if _, err := b.Apply(ctx, b.db, "i1", d); err != nil {
		t.Fatal(err)
	}
	s := await(t, watcher, "i1", caught)
	calls := w.drain()
	before(t, calls, "ensure key/k", "ensure "+mountKey)
	in := w.inputsOf(mountKey)
	if in["key"].Key != key.Key() || in[RoleFrom].Key != vmA.Key() || in[RoleTo].Key != diskA.Key() {
		t.Fatalf("mount inputs = %+v", in)
	}
	if s.Edges[0].Refs["key"] != key.Key() {
		t.Fatalf("edge refs = %v", s.Edges[0].Refs)
	}

	// A new key means new outputs: the edge is ensured again.
	d.Nodes[3].Spec = spec(`{"v":2}`)
	gen, err := b.Apply(ctx, b.db, "i1", d)
	if err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && s.ObservedGeneration == gen })
	if calls := w.drain(); !slices.Equal(calls, []string{"ensure key/k", "ensure " + mountKey}) {
		t.Fatalf("calls after changing the key = %v", calls)
	}

	// Removing both: the edge goes before the key it references.
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, vmA, diskA}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", func(s State) bool { return s.Caught() && len(s.Edges) == 0 && len(s.Nodes) == 3 })
	before(t, w.drain(), "remove "+mountKey, "delete key/k")
}

func TestController_movedNodeLetsGoOfItsOldReferenceOnlyOnceMoved(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	b := testBraid(t, worldRegistry(t, w))
	watcher := watch(t, b, Filter{})
	runController(t, b)
	netB := Node{Kind: "net", Name: "b"}
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA, netB, vmA}}); err != nil {
		t.Fatal(err)
	}
	await(t, watcher, "i1", caught)
	w.drain()

	// One Apply moves the vm to net/b and drops net/n, which it was in.
	vm := vmA
	vm.Refs = map[string]NodeKey{"network": netB.Key()}
	gen, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netB, vm}})
	if err != nil {
		t.Fatal(err)
	}
	s := await(t, watcher, "i1", func(s State) bool {
		return s.Caught() && s.ObservedGeneration == gen && len(s.Nodes) == 2
	})
	if calls := w.drain(); !slices.Equal(calls, []string{"ensure " + vmKey, "delete " + netKey}) {
		t.Fatalf("calls = %v, want the vm moved before its old network is deleted", calls)
	}
	if got := nodeStatus(t, s, vm.Key()).Refs; got["network"] != netB.Key() || len(got) != 1 {
		t.Fatalf("vm refs = %v", got)
	}
	var held int
	if err := b.db.QueryRow(ctx, "SELECT count(*) FROM braid_node_ref WHERE stale").Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held != 0 {
		t.Fatalf("%d old references still held after the move", held)
	}
}
