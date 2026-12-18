package braid

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/Anhui-tqhuang/eddy"
)

type nopNode struct{}

func (nopNode) Ensure(context.Context, NodeRequest) (Result, error) { return Result{}, nil }
func (nopNode) Read(context.Context, NodeRequest) (Result, error)   { return Result{}, nil }
func (nopNode) Delete(context.Context, NodeRequest) error           { return nil }

type nopEdge struct{}

func (nopEdge) Ensure(context.Context, EdgeRequest) (Result, error) { return Result{}, nil }
func (nopEdge) Remove(context.Context, EdgeRequest) error           { return nil }

func TestRegistry_registrationErrors(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(r *Registry) error
		wantErr string
	}{
		{"empty_node_kind", func(r *Registry) error { return r.Node("", nopNode{}) }, "empty kind"},
		{"nil_node_driver", func(r *Registry) error { return r.Node("net", nil) }, "nil driver"},
		{"duplicate_node_kind", func(r *Registry) error {
			_ = r.Node("net", nopNode{})
			return r.Node("net", nopNode{})
		}, "registered twice"},
		{"ref_to_own_kind", func(r *Registry) error { return r.Node("net", nopNode{}, Ref("parent", "net")) }, "its own kind"},
		{"empty_role", func(r *Registry) error { return r.Node("vm", nopNode{}, Ref("", "net")) }, "empty role"},
		{"empty_ref_kind", func(r *Registry) error { return r.Node("vm", nopNode{}, Ref("network", "")) }, "empty kind"},
		{"duplicate_role", func(r *Registry) error {
			return r.Node("vm", nopNode{}, Ref("network", "net"), Ref("network", "subnet"))
		}, "role \"network\" declared twice"},
		{"empty_edge_kind", func(r *Registry) error { return r.Edge("", "a", "b", nopEdge{}) }, "empty kind"},
		{"nil_edge_driver", func(r *Registry) error { return r.Edge("attach", "a", "b", nil) }, "nil driver"},
		{"edge_without_endpoint_kinds", func(r *Registry) error { return r.Edge("attach", "", "b", nopEdge{}) }, "endpoint"},
		{"edge_role_from_is_reserved", func(r *Registry) error {
			return r.Edge("attach", "a", "b", nopEdge{}, Ref("from", "c"))
		}, "reserved"},
		{"edge_named_like_node", func(r *Registry) error {
			_ = r.Node("net", nopNode{})
			return r.Edge("net", "net", "net", nopEdge{})
		}, "registered twice"},
		{"too_long", func(r *Registry) error { return r.Node(strings.Repeat("x", 101), nopNode{}) }, "too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.setup(NewRegistry())
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tt.wantErr)
			}
		})
	}
}

func TestRegistry_compileErrors(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(r *Registry)
		wantErr string
	}{
		{"empty", func(*Registry) {}, "no node kinds"},
		{"unknown_ref_kind", func(r *Registry) {
			_ = r.Node("vm", nopNode{}, Ref("network", "net"))
		}, `unknown kind "net"`},
		{"unknown_edge_endpoint", func(r *Registry) {
			_ = r.Node("vm", nopNode{})
			_ = r.Edge("attach", "vm", "disk", nopEdge{})
		}, `unknown node kind "disk"`},
		{"unknown_edge_ref_kind", func(r *Registry) {
			_ = r.Node("vm", nopNode{})
			_ = r.Edge("attach", "vm", "vm", nopEdge{}, Ref("key", "key"))
		}, `unknown kind "key"`},
		{"cycle", func(r *Registry) {
			_ = r.Node("a", nopNode{}, Ref("x", "c"))
			_ = r.Node("b", nopNode{}, Ref("x", "a"))
			_ = r.Node("c", nopNode{}, Ref("x", "b"))
		}, "cycle"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewRegistry()
			tt.setup(r)
			_, err := r.compile()
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tt.wantErr)
			}
		})
	}
}

func TestRegistry_compile_refsAndOrder(t *testing.T) {
	r := NewRegistry()
	// Registered out of dependency order on purpose.
	must(t, r.Node("vm", nopNode{}, Ref("subnet", "subnet"), Ref("boot", "disk")))
	must(t, r.Node("subnet", nopNode{}, Ref("network", "net")))
	must(t, r.Node("net", nopNode{}))
	must(t, r.Node("disk", nopNode{}, Scheduling(eddy.MaxWorkers(2))))
	must(t, r.Node("key", nopNode{}))
	must(t, r.Edge("attach", "vm", "disk", nopEdge{}, Ref("key", "key")))

	c, err := r.compile()
	if err != nil {
		t.Fatal(err)
	}
	if got := c.nodes["vm"].refs; !maps.Equal(got, map[string]string{"subnet": "subnet", "boot": "disk"}) {
		t.Fatalf("vm refs = %v", got)
	}
	if got := c.edges["attach"].refs; !maps.Equal(got, map[string]string{"key": "key"}) {
		t.Fatalf("attach refs = %v", got)
	}
	// Order lists every node kind after the kinds it references.
	pos := map[string]int{}
	for i, k := range c.order {
		pos[k] = i
	}
	for kind, nk := range c.nodes {
		for _, dep := range nk.refs {
			if pos[dep] >= pos[kind] {
				t.Errorf("order %v puts %s before %s, which it references", c.order, kind, dep)
			}
		}
	}
	if e := c.edges["attach"]; e.from != "vm" || e.to != "disk" {
		t.Fatalf("edge attach = %+v", e)
	}
	if len(c.nodes["disk"].sched) != 1 {
		t.Fatal("scheduling options were not kept")
	}
}

func TestRegistry_compile_isACopy(t *testing.T) {
	r := NewRegistry()
	must(t, r.Node("net", nopNode{}))
	c, err := r.compile()
	if err != nil {
		t.Fatal(err)
	}
	must(t, r.Node("vm", nopNode{}))
	if _, ok := c.nodes["vm"]; ok {
		t.Fatal("a kind registered after compile reached the compiled registry")
	}
	if !slices.Equal(c.order, []string{"net"}) {
		t.Fatalf("order = %v", c.order)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
