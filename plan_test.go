package braid

import (
	"reflect"
	"testing"
)

// Element ids used below.
const (
	netID int64 = iota + 1
	vmID
	diskID
	attachID
	net2ID
	keyID
)

// n builds a planner node; a vm references net unless mods say otherwise.
func n(id int64, kind string, state ElementState, mods ...func(*pNode)) pNode {
	p := pNode{ID: id, Kind: kind, Want: true, State: state, Dirty: state == StatePending}
	if kind == "vm" {
		p.Refs = []int64{netID}
	}
	for _, m := range mods {
		m(&p)
	}
	return p
}

func e(id int64, from, to int64, state ElementState, mods ...func(*pEdge)) pEdge {
	p := pEdge{ID: id, Kind: "attach", From: from, To: to, Want: true, State: state, Dirty: state == StatePending}
	for _, m := range mods {
		m(&p)
	}
	return p
}

var (
	unwanted     = func(p *pNode) { p.Want = false }
	dirty        = func(p *pNode) { p.Dirty = true }
	shared       = func(p *pNode) { p.Shared = true }
	readDue      = func(p *pNode) { p.ReadDue = true }
	edgeUnwanted = func(p *pEdge) { p.Want = false }
	refs         = func(ids ...int64) func(*pNode) { return func(p *pNode) { p.Refs = ids } }
	edgeRefs     = func(ids ...int64) func(*pEdge) { return func(p *pEdge) { p.Refs = ids } }
	holds        = func(ids ...int64) func(*pNode) { return func(p *pNode) { p.Holds = ids } }
)

func TestPlan(t *testing.T) {
	tests := []struct {
		name string
		in   planInput
		want plan
	}{
		{
			name: "fresh_instance_creates_independent_nodes_first",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StatePending), n(vmID, "vm", StatePending), n(diskID, "disk", StatePending)},
				Edges: []pEdge{e(attachID, vmID, diskID, StatePending)},
			},
			want: plan{EnsureNodes: []int64{netID, diskID}, Phase: PhaseChanging},
		},
		{
			name: "node_waits_for_its_dependency_kind",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady), n(vmID, "vm", StatePending), n(diskID, "disk", StateEnsuring, dirty)},
				Edges: []pEdge{e(attachID, vmID, diskID, StatePending)},
			},
			want: plan{EnsureNodes: []int64{vmID, diskID}, Phase: PhaseChanging},
		},
		{
			name: "edge_waits_for_both_nodes",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady), n(vmID, "vm", StateReady), n(diskID, "disk", StateReady)},
				Edges: []pEdge{e(attachID, vmID, diskID, StatePending)},
			},
			want: plan{EnsureEdges: []int64{attachID}, Phase: PhaseChanging},
		},
		{
			name: "converged_is_ready",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady), n(vmID, "vm", StateReady), n(diskID, "disk", StateReady)},
				Edges: []pEdge{e(attachID, vmID, diskID, StateReady)},
			},
			want: plan{Phase: PhaseReady},
		},
		{
			name: "update_runs_dependency_first",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady, dirty), n(vmID, "vm", StateReady, dirty)},
			},
			want: plan{EnsureNodes: []int64{netID}, Phase: PhaseChanging},
		},
		{
			name: "delete_removes_edges_first",
			in: planInput{
				Deleting: true,
				Nodes:    []pNode{n(netID, "net", StateReady, unwanted), n(vmID, "vm", StateReady, unwanted), n(diskID, "disk", StateReady, unwanted)},
				Edges:    []pEdge{e(attachID, vmID, diskID, StateReady, edgeUnwanted)},
			},
			want: plan{RemoveEdges: []int64{attachID}, Phase: PhaseDeleting},
		},
		{
			name: "delete_removes_dependents_before_dependencies",
			in: planInput{
				Deleting: true,
				Nodes:    []pNode{n(netID, "net", StateReady, unwanted), n(vmID, "vm", StateReady, unwanted), n(diskID, "disk", StateReady, unwanted)},
			},
			want: plan{RemoveNodes: []int64{vmID, diskID}, Phase: PhaseDeleting},
		},
		{
			name: "delete_last_node",
			in: planInput{
				Deleting: true,
				Nodes:    []pNode{n(netID, "net", StateRemoving, unwanted)},
			},
			want: plan{RemoveNodes: []int64{netID}, Phase: PhaseDeleting},
		},
		{
			name: "delete_finished",
			in:   planInput{Deleting: true},
			want: plan{Phase: PhaseDeleting, Done: true},
		},
		{
			name: "edge_dropped_from_desired_is_removed",
			in: planInput{
				Nodes: []pNode{n(vmID, "vm", StateReady), n(diskID, "disk", StateReady)},
				Edges: []pEdge{e(attachID, vmID, diskID, StateReady, edgeUnwanted)},
			},
			want: plan{RemoveEdges: []int64{attachID}, Phase: PhaseChanging},
		},
		{
			name: "failed_node_degrades_and_blocks_its_edge",
			in: planInput{
				Nodes: []pNode{n(vmID, "vm", StateFailed, dirty), n(diskID, "disk", StateReady), n(netID, "net", StateReady)},
				Edges: []pEdge{e(attachID, vmID, diskID, StatePending)},
			},
			want: plan{Phase: PhaseDegraded},
		},
		{
			name: "shared_node_is_ensured_without_dependencies",
			in: planInput{
				Nodes: []pNode{n(diskID, "disk", StatePending, shared), n(vmID, "vm", StatePending), n(netID, "net", StatePending)},
			},
			want: plan{EnsureNodes: []int64{netID, diskID}, Phase: PhaseChanging},
		},
		{
			name: "shared_node_use_dropped_after_its_edges",
			in: planInput{
				Nodes: []pNode{n(diskID, "disk", StateReady, shared, unwanted), n(vmID, "vm", StateReady), n(netID, "net", StateReady)},
				Edges: []pEdge{e(attachID, vmID, diskID, StateReady, edgeUnwanted)},
			},
			want: plan{RemoveEdges: []int64{attachID}, Phase: PhaseChanging},
		},
		{
			name: "shared_node_use_dropped",
			in: planInput{
				Nodes: []pNode{n(diskID, "disk", StateReady, shared, unwanted), n(vmID, "vm", StateReady), n(netID, "net", StateReady)},
			},
			want: plan{DropUses: []int64{diskID}, Phase: PhaseChanging},
		},
		{
			name: "blocked_with_nothing_in_flight_is_waiting",
			in: planInput{
				// net is no longer wanted but vm still is: vm cannot be
				// ensured without net, and net cannot go while vm exists.
				Nodes: []pNode{n(netID, "net", StateReady, unwanted), n(vmID, "vm", StateReady, dirty)},
			},
			want: plan{Phase: PhaseWaiting},
		},
		{
			name: "settled_node_due_for_read",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady, readDue), n(diskID, "disk", StateReady)},
			},
			want: plan{ReadNodes: []int64{netID}, Phase: PhaseReady},
		},
		{
			name: "node_waits_only_for_the_node_it_references",
			in: planInput{
				// vm references net2, which is ready; net is still pending.
				Nodes: []pNode{n(netID, "net", StateEnsuring, dirty), n(net2ID, "net", StateReady), n(vmID, "vm", StatePending, refs(net2ID))},
			},
			want: plan{EnsureNodes: []int64{netID, vmID}, Phase: PhaseChanging},
		},
		{
			name: "unreferenced_node_is_removed_while_others_stay",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady, unwanted), n(net2ID, "net", StateReady), n(vmID, "vm", StateReady, refs(net2ID))},
			},
			want: plan{RemoveNodes: []int64{netID}, Phase: PhaseChanging},
		},
		{
			name: "old_reference_holds_its_target_until_the_node_is_ensured_again",
			in: planInput{
				// vm moved from net to net2 and net was dropped: vm must be
				// ensured with net2 before net can go.
				Nodes: []pNode{n(netID, "net", StateReady, unwanted), n(net2ID, "net", StateReady), n(vmID, "vm", StateReady, dirty, refs(net2ID), holds(netID))},
			},
			want: plan{EnsureNodes: []int64{vmID}, Phase: PhaseChanging},
		},
		{
			name: "edge_waits_for_the_node_it_references",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady), n(vmID, "vm", StateReady), n(diskID, "disk", StateReady), n(keyID, "key", StatePending)},
				Edges: []pEdge{e(attachID, vmID, diskID, StatePending, edgeRefs(keyID))},
			},
			want: plan{EnsureNodes: []int64{keyID}, Phase: PhaseChanging},
		},
		{
			name: "node_referenced_by_an_edge_waits_for_its_removal",
			in: planInput{
				Nodes: []pNode{n(netID, "net", StateReady), n(vmID, "vm", StateReady), n(diskID, "disk", StateReady), n(keyID, "key", StateReady, unwanted)},
				Edges: []pEdge{e(attachID, vmID, diskID, StateReady, edgeRefs(keyID), edgeUnwanted)},
			},
			want: plan{RemoveEdges: []int64{attachID}, Phase: PhaseChanging},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := makePlan(tt.in)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("plan =\n  %+v\nwant\n  %+v", got, tt.want)
			}
		})
	}
}
