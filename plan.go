package braid

import "slices"

// ElementState is where one node or edge stands.
type ElementState string

const (
	// StatePending: created or changed, not yet picked up.
	StatePending ElementState = "pending"
	// StateEnsuring: its driver's Ensure is scheduled or running.
	StateEnsuring ElementState = "ensuring"
	// StateReady: its driver last succeeded with the current spec.
	StateReady ElementState = "ready"
	// StateFailed: its driver failed for good; the next Apply retries it.
	StateFailed ElementState = "failed"
	// StateRemoving: its driver's Delete or Remove is scheduled or running.
	StateRemoving ElementState = "removing"
)

// Phase is an instance's state, rolled up from its elements.
type Phase string

const (
	// PhaseWaiting: work remains but none can start yet, such as just
	// after Apply, or while blocked on a node that cannot change.
	PhaseWaiting Phase = "waiting"
	// PhaseChanging: drivers are working.
	PhaseChanging Phase = "changing"
	// PhaseReady: every element matches the desired state.
	PhaseReady Phase = "ready"
	// PhaseDegraded: an element failed for good.
	PhaseDegraded Phase = "degraded"
	// PhaseDeleting: Delete was called and elements are being removed.
	PhaseDeleting Phase = "deleting"
	// PhaseDeleted: everything is removed and the instance is gone. Only
	// Watch reports it, once.
	PhaseDeleted Phase = "deleted"
)

// pNode is one node as the planner sees it.
type pNode struct {
	ID     int64
	Kind   string
	Shared bool
	// Want: an instance node is still desired; for a shared node, the
	// instance still uses it.
	Want bool
	// Dirty: the spec differs from what the driver last ensured.
	Dirty   bool
	State   ElementState
	ReadDue bool // settled, and not read for a while
}

// pEdge is one edge as the planner sees it.
type pEdge struct {
	ID       int64
	Kind     string
	From, To int64
	Want     bool
	Dirty    bool
	State    ElementState
}

type planInput struct {
	Deleting bool
	Nodes    []pNode
	Edges    []pEdge
}

// plan is what one planner pass decides: which elements to hand to their
// drivers, and the instance's phase.
type plan struct {
	EnsureNodes, RemoveNodes, ReadNodes []int64
	EnsureEdges, RemoveEdges            []int64
	// DropUses are shared nodes this instance no longer uses and nothing in
	// it depends on any more.
	DropUses []int64
	Phase    Phase
	// Done: the instance is being deleted and nothing is left.
	Done bool
}

// plan decides the next step for one instance. Creation and update follow
// dependencies (a node after every node of the kinds it comes After, an edge
// after both its nodes); removal goes the other way. An element is handed to
// its driver only when everything it waits for is settled, so every element
// the plan lists can proceed now, in parallel.
//
// The element graph cannot have a cycle: node dependencies follow the kind
// graph, which compile checked, and nothing depends on an edge.
func (c *compiled) plan(in planInput) plan {
	byID := make(map[int64]pNode, len(in.Nodes))
	for _, nd := range in.Nodes {
		byID[nd.ID] = nd
	}
	var p plan
	var failed, work, inFlight bool
	for _, nd := range in.Nodes {
		switch {
		case nd.State == StateFailed:
			failed = true
			work = true
		case nd.Want && (nd.Dirty || nd.State != StateReady):
			work = true
			if c.nodeDepsSettled(nd, in.Nodes) {
				p.EnsureNodes = append(p.EnsureNodes, nd.ID)
			}
		case !nd.Want:
			work = true
			if !c.nodeHasDependents(nd, in.Nodes, in.Edges) {
				if nd.Shared {
					p.DropUses = append(p.DropUses, nd.ID)
				} else {
					p.RemoveNodes = append(p.RemoveNodes, nd.ID)
				}
			}
		case nd.ReadDue:
			p.ReadNodes = append(p.ReadNodes, nd.ID)
		}
		inFlight = inFlight || nd.State == StateEnsuring || nd.State == StateRemoving
	}
	for _, ed := range in.Edges {
		switch {
		case ed.State == StateFailed:
			failed = true
			work = true
		case ed.Want && (ed.Dirty || ed.State != StateReady):
			work = true
			if settled(byID[ed.From]) && settled(byID[ed.To]) {
				p.EnsureEdges = append(p.EnsureEdges, ed.ID)
			}
		case !ed.Want:
			work = true
			p.RemoveEdges = append(p.RemoveEdges, ed.ID)
		}
		inFlight = inFlight || ed.State == StateEnsuring || ed.State == StateRemoving
	}
	for _, ids := range [][]int64{p.EnsureNodes, p.RemoveNodes, p.ReadNodes, p.EnsureEdges, p.RemoveEdges, p.DropUses} {
		slices.Sort(ids)
	}
	acting := len(p.EnsureNodes)+len(p.RemoveNodes)+len(p.EnsureEdges)+len(p.RemoveEdges)+len(p.DropUses) > 0
	switch {
	case in.Deleting:
		p.Phase = PhaseDeleting
		p.Done = len(in.Nodes) == 0 && len(in.Edges) == 0
	case failed:
		p.Phase = PhaseDegraded
	case !work:
		p.Phase = PhaseReady
	case acting || inFlight:
		p.Phase = PhaseChanging
	default:
		p.Phase = PhaseWaiting
	}
	return p
}

// settled reports whether a node can be relied on: wanted, ready, and
// ensured with its current spec.
func settled(nd pNode) bool { return nd.Want && nd.State == StateReady && !nd.Dirty }

// nodeDepsSettled reports whether every node nd waits for is settled.
// Shared nodes wait for nothing.
func (c *compiled) nodeDepsSettled(nd pNode, nodes []pNode) bool {
	if nd.Shared {
		return true
	}
	deps := c.nodes[nd.Kind].deps
	for _, other := range nodes {
		if deps[other.Kind] && !settled(other) {
			return false
		}
	}
	return true
}

// nodeHasDependents reports whether anything still present waits for nd:
// an edge joining it, or an instance node of a kind that comes after it.
func (c *compiled) nodeHasDependents(nd pNode, nodes []pNode, edges []pEdge) bool {
	for _, ed := range edges {
		if ed.From == nd.ID || ed.To == nd.ID {
			return true
		}
	}
	for _, other := range nodes {
		if !other.Shared && c.nodes[other.Kind].deps[nd.Kind] {
			return true
		}
	}
	return false
}
