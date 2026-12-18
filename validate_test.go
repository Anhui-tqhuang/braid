package braid

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func testCompiled(t *testing.T) *compiled {
	t.Helper()
	r := NewRegistry()
	must(t, r.Node("net", nopNode{}))
	must(t, r.Node("vm", nopNode{}, Ref("network", "net")))
	must(t, r.Node("disk", nopNode{}))
	must(t, r.Node("key", nopNode{}))
	must(t, r.Edge("attach", "vm", "disk", nopEdge{}))
	must(t, r.Edge("mount", "vm", "disk", nopEdge{}, Ref("key", "key")))
	c, err := r.compile()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func spec(s string) json.RawMessage { return json.RawMessage(s) }

func TestValidate(t *testing.T) {
	net := Node{Kind: "net", Name: "n"}
	vm := Node{Kind: "vm", Name: "a", Spec: spec(`{"size":1}`), Refs: map[string]NodeKey{"network": net.Key()}}
	disk := Node{Kind: "disk", Name: "d"}
	key := Node{Kind: "key", Name: "k"}
	attach := Edge{Kind: "attach", From: vm.Key(), To: disk.Key()}
	mount := Edge{Kind: "mount", From: vm.Key(), To: disk.Key(), Refs: map[string]NodeKey{"key": key.Key()}}
	withRefs := func(n Node, refs map[string]NodeKey) Node { n.Refs = refs; return n }
	tests := []struct {
		name    string
		d       Desired
		wantErr string // empty: valid
	}{
		{"empty_is_valid", Desired{}, ""},
		{"nodes_and_edge", Desired{Nodes: []Node{net, vm, disk}, Edges: []Edge{attach}}, ""},
		{"shared_endpoint", Desired{Nodes: []Node{net, vm, {Kind: "disk", Name: "d", Shared: true}}, Edges: []Edge{attach}}, ""},
		{"ref_to_shared_node", Desired{Nodes: []Node{{Kind: "net", Name: "n", Shared: true}, vm}}, ""},
		{"edge_ref", Desired{Nodes: []Node{net, vm, disk, key}, Edges: []Edge{mount}}, ""},
		{"missing_role", Desired{Nodes: []Node{net, withRefs(vm, nil)}}, `missing reference "network"`},
		{"undeclared_role", Desired{Nodes: []Node{net, withRefs(vm, map[string]NodeKey{"network": net.Key(), "x": net.Key()})}}, `unknown role "x"`},
		{"ref_wrong_kind", Desired{Nodes: []Node{disk, withRefs(vm, map[string]NodeKey{"network": disk.Key()})}}, "must be a net"},
		{"ref_not_declared", Desired{Nodes: []Node{vm}}, "net/n is not declared"},
		{"shared_node_with_refs", Desired{Nodes: []Node{net, {Kind: "vm", Name: "s", Shared: true, Refs: map[string]NodeKey{"network": net.Key()}}}}, "shared node cannot have references"},
		{"edge_missing_role", Desired{Nodes: []Node{net, vm, disk, key}, Edges: []Edge{{Kind: "mount", From: vm.Key(), To: disk.Key()}}}, `missing reference "key"`},
		{"unknown_node_kind", Desired{Nodes: []Node{{Kind: "lb", Name: "x"}}}, `unknown node kind "lb"`},
		{"empty_name", Desired{Nodes: []Node{{Kind: "vm"}}}, "empty name"},
		{"duplicate_node", Desired{Nodes: []Node{net, vm, vm}}, "vm/a declared twice"},
		{"duplicate_across_shared", Desired{Nodes: []Node{disk, {Kind: "disk", Name: "d", Shared: true}}}, "disk/d declared twice"},
		{"bad_node_spec", Desired{Nodes: []Node{{Kind: "vm", Name: "a", Spec: spec(`{`)}}}, "not valid JSON"},
		{"unknown_edge_kind", Desired{Nodes: []Node{net, vm, disk}, Edges: []Edge{{Kind: "peer", From: vm.Key(), To: disk.Key()}}}, `unknown edge kind "peer"`},
		{"wrong_endpoint_kind", Desired{Nodes: []Node{net, vm, disk}, Edges: []Edge{{Kind: "attach", From: disk.Key(), To: vm.Key()}}}, "joins vm to disk"},
		{"missing_endpoint", Desired{Nodes: []Node{net, vm}, Edges: []Edge{attach}}, "disk/d is not declared"},
		{"duplicate_edge", Desired{Nodes: []Node{net, vm, disk}, Edges: []Edge{attach, attach}}, "declared twice"},
		{"bad_edge_spec", Desired{Nodes: []Node{net, vm, disk}, Edges: []Edge{{Kind: "attach", From: vm.Key(), To: disk.Key(), Spec: spec(`nope`)}}}, "not valid JSON"},
	}
	c := testCompiled(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := c.validate(tt.d)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tt.wantErr)
			}
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want it to wrap ErrInvalid", err)
			}
		})
	}
}

func TestSpecOrNull(t *testing.T) {
	tests := []struct {
		in   json.RawMessage
		want string
	}{
		{nil, "null"},
		{spec(""), "null"},
		{spec(`{"a":1}`), `{"a":1}`},
	}
	for _, tt := range tests {
		if got := string(specOrNull(tt.in)); got != tt.want {
			t.Errorf("specOrNull(%q) = %s, want %s", tt.in, got, tt.want)
		}
	}
}
