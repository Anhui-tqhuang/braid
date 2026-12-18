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
	after  []string
	sched  []eddy.SchedulingOption
	deps   kindSet // every kind this kind waits for, after compile
}

type edgeKind struct {
	from, to string
	driver   EdgeDriver
	sched    []eddy.SchedulingOption
}

// KindOption configures a node or edge kind.
type KindOption func(*kindOptions)

type kindOptions struct {
	after []string
	sched []eddy.SchedulingOption
}

// After makes nodes of this kind wait until every node of the given kinds in
// the same instance is ready, and makes those nodes wait for this kind's
// nodes to be deleted first. It is transitive. Edge kinds cannot use it: an
// edge always waits for the two nodes it joins.
func After(kinds ...string) KindOption {
	return func(o *kindOptions) { o.after = append(o.after, kinds...) }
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

// Node registers a node kind and its driver. Kinds named in After may be
// registered later; New checks that they exist and form no cycle.
func (r *Registry) Node(kind string, d NodeDriver, opts ...KindOption) error {
	if err := r.checkName(kind); err != nil {
		return fmt.Errorf("braid: Node: %w", err)
	}
	if d == nil {
		return fmt.Errorf("braid: Node(%s): nil driver", kind)
	}
	o := options(opts)
	if slices.Contains(o.after, kind) {
		return fmt.Errorf("braid: Node(%s): a kind cannot come after itself", kind)
	}
	r.nodes[kind] = &nodeKind{driver: d, after: o.after, sched: o.sched}
	return nil
}

// Edge registers an edge kind that joins a node of kind fromKind to a node
// of kind toKind, and its driver.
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
	if len(o.after) > 0 {
		return fmt.Errorf("braid: Edge(%s): After is for node kinds; an edge waits for its two nodes", kind)
	}
	r.edges[kind] = &edgeKind{from: fromKind, to: toKind, driver: d, sched: o.sched}
	return nil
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

// compiled is a checked copy of a Registry: every name resolves, the kind
// graph has no cycle, and each node kind knows all the kinds it waits for.
type compiled struct {
	nodes map[string]*nodeKind
	edges map[string]*edgeKind
	order []string // node kinds, each after the kinds it depends on
}

func (r *Registry) compile() (*compiled, error) {
	if len(r.nodes) == 0 {
		return nil, errors.New("braid: registry has no node kinds")
	}
	c := &compiled{nodes: map[string]*nodeKind{}, edges: map[string]*edgeKind{}}
	for name, nk := range r.nodes {
		for _, dep := range nk.after {
			if _, ok := r.nodes[dep]; !ok {
				return nil, fmt.Errorf("braid: node kind %q comes after unknown kind %q", name, dep)
			}
		}
		cp := *nk
		cp.after = slices.Clone(nk.after)
		cp.sched = slices.Clone(nk.sched)
		c.nodes[name] = &cp
	}
	for name, ek := range r.edges {
		for _, end := range []string{ek.from, ek.to} {
			if _, ok := r.nodes[end]; !ok {
				return nil, fmt.Errorf("braid: edge kind %q joins unknown node kind %q", name, end)
			}
		}
		cp := *ek
		cp.sched = slices.Clone(ek.sched)
		c.edges[name] = &cp
	}
	order, err := topoOrder(c.nodes)
	if err != nil {
		return nil, err
	}
	c.order = order
	// Closure in dependency order: a kind's dependencies are complete
	// before any kind that depends on it is visited.
	for _, name := range order {
		nk := c.nodes[name]
		nk.deps = kindSet{}
		for _, dep := range nk.after {
			nk.deps[dep] = true
			maps.Copy(nk.deps, c.nodes[dep].deps)
		}
	}
	return c, nil
}

// topoOrder sorts node kinds so that each comes after the kinds it names in
// After (Kahn's algorithm), or reports a cycle.
func topoOrder(nodes map[string]*nodeKind) ([]string, error) {
	waiting := map[string]int{}
	dependents := map[string][]string{}
	for name, nk := range nodes {
		waiting[name] += 0
		for _, dep := range nk.after {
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
		return nil, fmt.Errorf("braid: node kinds form a cycle through %s", strings.Join(stuck, ", "))
	}
	return order, nil
}

// kindSet is a set of kind names.
type kindSet map[string]bool

func (s kindSet) sorted() []string {
	if len(s) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(s))
}
