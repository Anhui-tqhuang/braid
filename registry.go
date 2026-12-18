package braid

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Anhui-tqhuang/eddy"
)

// maxKindLen bounds kind names, which become part of eddy kind names.
const maxKindLen = 100

// Roles every edge has: its two nodes. Edge kinds cannot declare them.
const (
	RoleFrom = "from"
	RoleTo   = "to"
)

// Registry holds the node and edge kinds a service knows, with the driver of
// each. Build one at startup and give the same registrations to the API side
// and the controller side, so both agree on kinds and scheduling. It is not
// safe for concurrent registration; New takes a copy.
type Registry struct {
	nodes map[string]*nodeKind
	edges map[string]*edgeKind
}

type nodeKind struct {
	driver NodeDriver
	refs   map[string]string // role -> kind of the node it must point at
	sched  []eddy.SchedulingOption
}

type edgeKind struct {
	from, to string
	driver   EdgeDriver
	refs     map[string]string
	sched    []eddy.SchedulingOption
}

// KindOption configures a node or edge kind.
type KindOption func(*kindOptions)

type kindOptions struct {
	refs  []roleKind
	sched []eddy.SchedulingOption
}

type roleKind struct{ role, kind string }

// Ref declares that every node (or edge) of this kind references one node
// of kind under role, as in a machine's "network". The reference is given
// in Node.Refs (or Edge.Refs) and is required. The referencing element is
// ensured after the node it references is ready, receives that node's
// outputs as Inputs[role], is ensured again when those outputs change, and
// is removed before the node it references.
func Ref(role, kind string) KindOption {
	return func(o *kindOptions) { o.refs = append(o.refs, roleKind{role, kind}) }
}

// Scheduling passes eddy scheduling options (eddy.MaxWorkers,
// eddy.Priority, eddy.Timeout) to the jobs that run this kind's driver.
func Scheduling(opts ...eddy.SchedulingOption) KindOption {
	return func(o *kindOptions) { o.sched = append(o.sched, opts...) }
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{nodes: map[string]*nodeKind{}, edges: map[string]*edgeKind{}}
}

// Node registers a node kind and its driver. Kinds named in Ref may be
// registered later; New checks that they exist and form no cycle.
func (r *Registry) Node(kind string, d NodeDriver, opts ...KindOption) error {
	if err := r.checkName(kind); err != nil {
		return fmt.Errorf("braid: Node: %w", err)
	}
	if d == nil {
		return fmt.Errorf("braid: Node(%s): nil driver", kind)
	}
	o := options(opts)
	refs, err := roles(o.refs, nil)
	if err != nil {
		return fmt.Errorf("braid: Node(%s): %w", kind, err)
	}
	for _, target := range refs {
		if target == kind {
			return fmt.Errorf("braid: Node(%s): a kind cannot reference its own kind", kind)
		}
	}
	r.nodes[kind] = &nodeKind{driver: d, refs: refs, sched: o.sched}
	return nil
}

// Edge registers an edge kind that joins a node of kind fromKind to a node
// of kind toKind, and its driver. The two nodes reach the driver as
// Inputs[RoleFrom] and Inputs[RoleTo], beside any roles declared with Ref.
func (r *Registry) Edge(kind, fromKind, toKind string, d EdgeDriver, opts ...KindOption) error {
	if err := r.checkName(kind); err != nil {
		return fmt.Errorf("braid: Edge: %w", err)
	}
	if d == nil {
		return fmt.Errorf("braid: Edge(%s): nil driver", kind)
	}
	if fromKind == "" || toKind == "" {
		return fmt.Errorf("braid: Edge(%s): empty endpoint kind", kind)
	}
	o := options(opts)
	refs, err := roles(o.refs, []string{RoleFrom, RoleTo})
	if err != nil {
		return fmt.Errorf("braid: Edge(%s): %w", kind, err)
	}
	r.edges[kind] = &edgeKind{from: fromKind, to: toKind, driver: d, refs: refs, sched: o.sched}
	return nil
}

func roles(decl []roleKind, reserved []string) (map[string]string, error) {
	refs := make(map[string]string, len(decl))
	for _, rk := range decl {
		switch {
		case rk.role == "":
			return nil, errors.New("Ref: empty role")
		case rk.kind == "":
			return nil, fmt.Errorf("Ref(%s): empty kind", rk.role)
		case slices.Contains(reserved, rk.role):
			return nil, fmt.Errorf("Ref(%s): role is reserved for an edge's nodes", rk.role)
		}
		if _, dup := refs[rk.role]; dup {
			return nil, fmt.Errorf("Ref: role %q declared twice", rk.role)
		}
		refs[rk.role] = rk.kind
	}
	return refs, nil
}

func (r *Registry) checkName(kind string) error {
	switch {
	case kind == "":
		return errors.New("empty kind")
	case len(kind) > maxKindLen:
		return fmt.Errorf("kind %.20q...: too long (at most %d bytes)", kind, maxKindLen)
	}
	if _, ok := r.nodes[kind]; ok {
		return fmt.Errorf("kind %q registered twice", kind)
	}
	if _, ok := r.edges[kind]; ok {
		return fmt.Errorf("kind %q registered twice", kind)
	}
	return nil
}

func options(opts []KindOption) kindOptions {
	var o kindOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// compiled is a checked copy of a Registry: every kind name resolves and the
// kinds nodes reference form no cycle, so no set of node references can
// form one either.
type compiled struct {
	nodes map[string]*nodeKind
	edges map[string]*edgeKind
	order []string // node kinds, each after the kinds it references
}

func (r *Registry) compile() (*compiled, error) {
	if len(r.nodes) == 0 {
		return nil, errors.New("braid: registry has no node kinds")
	}
	c := &compiled{nodes: map[string]*nodeKind{}, edges: map[string]*edgeKind{}}
	for name, nk := range r.nodes {
		if err := knownKinds(r.nodes, nk.refs); err != nil {
			return nil, fmt.Errorf("braid: node kind %q references %w", name, err)
		}
		cp := *nk
		cp.refs = maps.Clone(nk.refs)
		cp.sched = slices.Clone(nk.sched)
		c.nodes[name] = &cp
	}
	for name, ek := range r.edges {
		for _, end := range []string{ek.from, ek.to} {
			if _, ok := r.nodes[end]; !ok {
				return nil, fmt.Errorf("braid: edge kind %q joins unknown node kind %q", name, end)
			}
		}
		if err := knownKinds(r.nodes, ek.refs); err != nil {
			return nil, fmt.Errorf("braid: edge kind %q references %w", name, err)
		}
		cp := *ek
		cp.refs = maps.Clone(ek.refs)
		cp.sched = slices.Clone(ek.sched)
		c.edges[name] = &cp
	}
	order, err := topoOrder(c.nodes)
	if err != nil {
		return nil, err
	}
	c.order = order
	return c, nil
}

func knownKinds(nodes map[string]*nodeKind, refs map[string]string) error {
	for _, role := range slices.Sorted(maps.Keys(refs)) {
		if _, ok := nodes[refs[role]]; !ok {
			return fmt.Errorf("unknown kind %q as %q", refs[role], role)
		}
	}
	return nil
}

// topoOrder sorts node kinds so that each comes after the kinds it
// references (Kahn's algorithm), or reports a cycle.
func topoOrder(nodes map[string]*nodeKind) ([]string, error) {
	waiting := map[string]int{}
	dependents := map[string][]string{}
	for name, nk := range nodes {
		waiting[name] += 0
		for _, dep := range distinct(nk.refs) {
			waiting[name]++
			dependents[dep] = append(dependents[dep], name)
		}
	}
	var ready, order []string
	for name, n := range waiting {
		if n == 0 {
			ready = append(ready, name)
		}
	}
	for len(ready) > 0 {
		slices.Sort(ready) // deterministic
		name := ready[0]
		ready = ready[1:]
		order = append(order, name)
		for _, d := range dependents[name] {
			if waiting[d]--; waiting[d] == 0 {
				ready = append(ready, d)
			}
		}
	}
	if len(order) < len(nodes) {
		var stuck []string
		for name, n := range waiting {
			if n > 0 {
				stuck = append(stuck, name)
			}
		}
		slices.Sort(stuck)
		return nil, fmt.Errorf("braid: node kinds form a cycle of references through %s", strings.Join(stuck, ", "))
	}
	return order, nil
}

// distinct returns the kinds refs point at, each once.
func distinct(refs map[string]string) []string {
	seen := map[string]bool{}
	var out []string
	for _, k := range refs {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}
