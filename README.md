<p align="center">
  <img src="docs/assets/logo-mark.svg" alt="braid" width="160">
</p>

<h1 align="center">braid</h1>

<p align="center">Graph reconciliation for Go, on <a href="https://github.com/Anhui-tqhuang/eddy">eddy</a>.<br>Declare a set of nodes and edges; braid orders the work and calls your drivers until reality matches.</p>

---

> **Status:** pre-alpha. The API may still change.

[eddy](https://github.com/Anhui-tqhuang/eddy) converges one row at a time. braid converges a *set*. A caller declares "this instance should be these nodes and these edges". braid stores that with a generation, diffs it against what it recorded, orders the work by dependency, and calls drivers until the recorded state matches. Postgres is still the only moving part: braid keeps its state in four tables of its own and leaves jobs, retries, resync and leader election to eddy.

braid knows nothing about what the nodes are. Its only concepts are **instance**, **node**, **edge**, **kind**, **driver** and **status**. Machines, volumes and "attached to" belong in your drivers.

## Install

```sh
go get github.com/Anhui-tqhuang/braid
```

## Quick start

**Register kinds** and their drivers once, at startup, on both the API side and the controller side:

```go
reg := braid.NewRegistry()
reg.Node("network", networks)                            // a NodeDriver
reg.Node("machine", machines, braid.Ref("network", "network")) // every machine references one network, as "network"
reg.Node("volume", volumes, braid.Scheduling(eddy.MaxWorkers(4), eddy.Timeout(5*time.Minute)))
reg.Node("key", keys)
reg.Edge("attached", "machine", "volume", attachments,   // an EdgeDriver; joins a machine to a volume
    braid.Ref("key", "key"))                             // and references the key to attach it with

db, _ := eddy.Open(ctx, pool)
braid.Migrate(ctx, pool)                                 // creates braid's tables if needed
b, _ := braid.New(db, reg)
```

**API:** submit the whole desired state of an instance. It is stored, and its reconcile is enqueued, in one transaction.

```go
gen, err := b.Apply(ctx, db, "acme/web", braid.Desired{
    Nodes: []braid.Node{
        {Kind: "network", Name: "net", Spec: json.RawMessage(`{"cidr":"10.0.0.0/16"}`)},
        {Kind: "machine", Name: "web-1", Spec: json.RawMessage(`{"size":"m"}`),
            Refs: map[string]braid.NodeKey{"network": {Kind: "network", Name: "net"}}},
        {Kind: "volume", Name: "data", Spec: json.RawMessage(`{"gb":100}`)},
        {Kind: "key", Name: "data-key"},
    },
    Edges: []braid.Edge{
        {Kind: "attached", From: braid.NodeKey{Kind: "machine", Name: "web-1"}, To: braid.NodeKey{Kind: "volume", Name: "data"},
            Refs: map[string]braid.NodeKey{"key": {Kind: "key", Name: "data-key"}}},
    },
})

b.Delete(ctx, db, "acme/web")                           // remove everything, in reverse order
```

**Controller:** run it on any number of replicas. eddy elects one leader.

```go
db.Run(ctx, b.Options()...)
```

**Watch** status without polling:

```go
w, _ := b.Watch(ctx, braid.Filter{Prefix: "acme/"})
defer w.Close()
for {
    s, err := w.Next(ctx)                               // first the full state, then each change
    if err != nil {
        return err
    }
    fmt.Println(s.Instance, s.Phase, s.ObservedGeneration, "/", s.Generation)
}
```

## Drivers

A driver makes one kind real. braid hands it the spec and stores what it returns, without looking inside either.

```go
type NodeDriver interface {
    Ensure(ctx context.Context, r braid.NodeRequest) (braid.Result, error) // create or update; idempotent
    Read(ctx context.Context, r braid.NodeRequest) (braid.Result, error)   // current state; braid.ErrGone if it vanished
    Delete(ctx context.Context, r braid.NodeRequest) error                 // gone already is not an error
}

type EdgeDriver interface {
    Ensure(ctx context.Context, r braid.EdgeRequest) (braid.Result, error)
    Remove(ctx context.Context, r braid.EdgeRequest) error
}
```

- **`Result{Status, Outputs}`.** Status is for callers to see. Outputs are for other drivers (see [References](#references)).
- **What a driver returns decides what happens next.** `nil` is done. An error is retried with backoff. `braid.Pending(d)` means started but not finished: braid checks again after `d`, saves the returned Status as progress, and does not count it as a failure. `braid.Permanent(err)` marks the element failed and the instance `degraded` until the next `Apply`.
- **Every call must be idempotent.** A call may be repeated after a crash or a lost reply.

## References

How does a machine learn about the network it was created in? Through braid, by a **reference**: the network's driver returns the network's id in its `Outputs`, and braid hands them to the machine's driver.

```go
reg.Node("machine", machines, braid.Ref("network", "network"))   // the kind declares the role

braid.Node{Kind: "machine", Name: "web-1", Spec: spec,            // each node names its target
    Refs: map[string]braid.NodeKey{"network": {Kind: "network", Name: "net-a"}}}

func (machines) Ensure(ctx context.Context, r braid.NodeRequest) (braid.Result, error) {
    net := r.Inputs["network"]                                    // braid.Input{Key, Outputs}
    var out struct{ ID string }
    json.Unmarshal(net.Outputs, &out)
    ...
}
```

- **A reference is between nodes, not kinds.** With two networks in an instance, each machine gets the one it names and waits only for that one.
- **Edges get the same.** An edge's two nodes are `Inputs[braid.RoleFrom]` and `Inputs[braid.RoleTo]`, and an edge kind can declare roles of its own with `Ref`, such as the key an attachment needs.
- **Outputs that change reach the elements that use them.** braid ensures an element with a hash of its spec and of the outputs of everything it references. When a referenced node's outputs change (it was updated, or recreated after drift), every element referencing it is ensured again, even though its own spec did not change.
- **Checked when written.** Every role a kind declares must be given, no other, and each must name a node of the declared kind in the same `Desired`. A shared node cannot have references, but instance nodes and edges may reference shared nodes.
- **Refs or an edge?** A reference says "I need this to exist first, and I read its outputs" (a machine in a network). An edge is a relationship with a lifecycle and driver of its own, made after both nodes exist (attaching a volume, granting access).

## How work is ordered

- **Creating and updating.** An element runs when it is new, its spec changed, or the outputs it references changed, and every node it references (for an edge, its two nodes too) is ready. Elements that can run all run at once.
- **Removing** goes the other way: a node goes once no edge joins it and nothing references it.
- **Specs are compared by their JSON value.** Key order and spacing don't count as a change.
- **Changing an edge's nodes** removes one edge and adds another, since an edge is identified by its kind and its two nodes. Changing a reference keeps the element and ensures it again with the new input.
- **A moved element lets go of the old target only once it has moved.** Until it is ensured with its new references, the nodes it referenced before stay held: one `Apply` can move a machine to another network and drop the old network, and the old network is deleted only after the machine is off it.
- **Cycles** between kinds are rejected by `New`, and a kind cannot reference its own kind, so references between nodes cannot form a cycle.
- **Drift.** Every ready node is read through its driver every `WithReadEvery` (10 minutes by default). A node that reports `ErrGone` is ensured again.

## Status

`b.Get(ctx, db, id)` and `b.Snapshot(ctx, filter)` return a `State`:

| Field | |
|---|---|
| `Phase` | `waiting` (accepted, nothing can start yet), `changing`, `ready`, `degraded` (an element failed for good), `deleting`; Watch also reports `deleted` once |
| `Generation` | Goes up on every `Apply` and `Delete` |
| `ObservedGeneration` | The generation last fully converged; `s.Caught()` is ready at the latest generation |
| `Version` | Goes up on every change to the instance or any of its elements; drawn from one sequence, so never reused |
| `Nodes`, `Edges` | Each element's spec, `Refs`, `State` (`pending`, `ensuring`, `ready`, `failed`, `removing`), `Removed`, the driver's last `Result`, and its last `Error` |

## Watch

`Watch` listens with `LISTEN braid` on a connection of its own. Every status change bumps the instance's version and sends `NOTIFY` in the same transaction, so a watcher never hears about a change that rolled back.

- **Full state first.** The first `Next` calls return every matching instance as it is now.
- **Latest state, not every step.** Changes close together may arrive as one. Versions only go up and are never reused, even by an instance deleted and created again, so stale reads are dropped.
- **Reconnects catch up.** If the connection drops, the watcher connects again and returns every instance that changed or vanished meanwhile.
- **A poll as a safety net** (`WithWatchPoll`, 30 seconds by default) compares versions in case a notification was missed. It keeps its own clock, so a stream of notifications does not put it off.

A caller that restarts takes the full state again by calling `Watch` (or `Snapshot`).

## Shared nodes

A node with `Shared: true` lives outside any one instance:

- **Created if absent**, and used by every instance that declares it. It keeps the spec it was created with: declaring it with another spec fails with `ErrSharedConflict`.
- **Kept when instances go.** Deleting an instance, or dropping the node from its desired state, only ends that instance's use, after its edges to the node are removed.
- **Removed only when you say so.** `b.ReleaseShared(ctx, db, key)` lets its driver delete it once no instance uses it. After that, declaring it fails with `ErrSharedReleased`.

A shared node has no references and waits for nothing; instance nodes and edges that reference it wait for it.

## Tables

`braid.Migrate` creates these in the connection's current schema:

| Table | Holds |
|---|---|
| `braid_instance` | id, generation, observed generation, phase, version |
| `braid_node` | Each node's spec, the hash of the spec and inputs last ensured, state, status, outputs and last error (`instance = ''` for shared nodes) |
| `braid_node_use` | Which instances use which shared nodes |
| `braid_edge` | Each edge, the same columns as a node |
| `braid_node_ref`, `braid_edge_ref` | References by role, from a node or an edge to the node it needs |

The jobs live in eddy's (River's) tables: `braid.instance` plans an instance, and `braid.node.<kind>` and `braid.edge.<kind>` run one element's driver. Every driver kind is its own eddy kind, so each has its own retries, and `braid.Scheduling` gives it eddy's `MaxWorkers`, `Priority` or `Timeout`.

## Options

| Option | Default | |
|---|---|---|
| `WithResync(d)` | 10m | How often every instance is planned again; 0 turns it off |
| `WithReadEvery(d)` | 10m | How often each ready node is read for drift; 0 turns it off |
| `WithWatchPoll(d)` | 30s | How often a Watcher checks for missed changes |
| `WithLogger(l)` | `slog.Default()` | |

## Development

```sh
make test      # unit tests
make test-db   # plus integration tests against Postgres
               # (TEST_DB_URL=postgres://localhost:5432/braid_test?sslmode=disable)
```

## License

MIT.
