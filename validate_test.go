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
	must(t, r.Node("vm", nopNode{}, After("net")))
	must(t, r.Node("disk", nopNode{}))
	must(t, r.Edge("attach", "vm", "disk", nopEdge{}))
	c, err := r.compile()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func spec(s string) json.RawMessage { return json.RawMessage(s) }

func TestValidate(t *testing.T) {
	vm := Node{Kind: "vm", Name: "a", Spec: spec(`{"size":1}`)}
	disk := Node{Kind: "disk", Name: "d"}
	attach := Edge{Kind: "attach", From: vm.Key(), To: disk.Key()}
	tests := []struct {
		name    string
		d       Desired
		wantErr string // empty: valid
	}{
		{"empty_is_valid", Desired{}, ""},
		{"nodes_and_edge", Desired{Nodes: []Node{vm, disk}, Edges: []Edge{attach}}, ""},
		{"shared_endpoint", Desired{Nodes: []Node{vm, {Kind: "disk", Name: "d", Shared: true}}, Edges: []Edge{attach}}, ""},
		{"unknown_node_kind", Desired{Nodes: []Node{{Kind: "lb", Name: "x"}}}, `unknown node kind "lb"`},
		{"empty_name", Desired{Nodes: []Node{{Kind: "vm"}}}, "empty name"},
		{"duplicate_node", Desired{Nodes: []Node{vm, vm}}, "vm/a declared twice"},
		{"duplicate_across_shared", Desired{Nodes: []Node{disk, {Kind: "disk", Name: "d", Shared: true}}}, "disk/d declared twice"},
		{"bad_node_spec", Desired{Nodes: []Node{{Kind: "vm", Name: "a", Spec: spec(`{`)}}}, "not valid JSON"},
		{"unknown_edge_kind", Desired{Nodes: []Node{vm, disk}, Edges: []Edge{{Kind: "peer", From: vm.Key(), To: disk.Key()}}}, `unknown edge kind "peer"`},
		{"wrong_endpoint_kind", Desired{Nodes: []Node{vm, disk}, Edges: []Edge{{Kind: "attach", From: disk.Key(), To: vm.Key()}}}, "joins vm to disk"},
		{"missing_endpoint", Desired{Nodes: []Node{vm}, Edges: []Edge{attach}}, "disk/d is not declared"},
		{"duplicate_edge", Desired{Nodes: []Node{vm, disk}, Edges: []Edge{attach, attach}}, "declared twice"},
		{"bad_edge_spec", Desired{Nodes: []Node{vm, disk}, Edges: []Edge{{Kind: "attach", From: vm.Key(), To: disk.Key(), Spec: spec(`nope`)}}}, "not valid JSON"},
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
