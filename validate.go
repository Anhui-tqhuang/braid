package braid

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// ErrInvalid is wrapped by every error Apply returns for a desired state
// that does not fit the registry.
var ErrInvalid = errors.New("braid: invalid desired state")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// validate checks a desired state against the registry before anything is
// written.
func (c *compiled) validate(d Desired) error {
	declared := make(map[NodeKey]bool, len(d.Nodes))
	for _, n := range d.Nodes {
		if _, ok := c.nodes[n.Kind]; !ok {
			return invalid("node %s: unknown node kind %q", n.Key(), n.Kind)
		}
		if n.Name == "" {
			return invalid("node of kind %s: empty name", n.Kind)
		}
		if declared[n.Key()] {
			return invalid("node %s declared twice", n.Key())
		}
		declared[n.Key()] = true
		if !validSpec(n.Spec) {
			return invalid("node %s: spec is not valid JSON", n.Key())
		}
	}
	for _, n := range d.Nodes {
		name := "node " + n.Key().String()
		if n.Shared && len(n.Refs) > 0 {
			return invalid("%s: a shared node cannot have references", name)
		}
		if n.Shared {
			continue
		}
		if err := checkRefs(name, c.nodes[n.Kind].refs, n.Refs, declared); err != nil {
			return err
		}
	}
	type edgeID struct {
		kind     string
		from, to NodeKey
	}
	seen := make(map[edgeID]bool, len(d.Edges))
	for _, e := range d.Edges {
		name := fmt.Sprintf("edge %s %s -> %s", e.Kind, e.From, e.To)
		ek, ok := c.edges[e.Kind]
		if !ok {
			return invalid("%s: unknown edge kind %q", name, e.Kind)
		}
		if e.From.Kind != ek.from || e.To.Kind != ek.to {
			return invalid("%s: kind %s joins %s to %s", name, e.Kind, ek.from, ek.to)
		}
		for _, end := range []NodeKey{e.From, e.To} {
			if !declared[end] {
				return invalid("%s: node %s is not declared", name, end)
			}
		}
		id := edgeID{e.Kind, e.From, e.To}
		if seen[id] {
			return invalid("%s declared twice", name)
		}
		seen[id] = true
		if !validSpec(e.Spec) {
			return invalid("%s: spec is not valid JSON", name)
		}
		if err := checkRefs(name, ek.refs, e.Refs, declared); err != nil {
			return err
		}
	}
	return nil
}

// checkRefs checks an element's references against the roles its kind
// declares: every role given, no other, each to a declared node of the
// declared kind.
func checkRefs(name string, roles map[string]string, refs map[string]NodeKey, declared map[NodeKey]bool) error {
	for _, role := range slices.Sorted(maps.Keys(roles)) {
		target, ok := refs[role]
		switch {
		case !ok:
			return invalid("%s: missing reference %q", name, role)
		case target.Kind != roles[role]:
			return invalid("%s: reference %q must be a %s, not %s", name, role, roles[role], target)
		case !declared[target]:
			return invalid("%s: reference %q: node %s is not declared", name, role, target)
		}
	}
	for _, role := range slices.Sorted(maps.Keys(refs)) {
		if _, ok := roles[role]; !ok {
			return invalid("%s: unknown role %q", name, role)
		}
	}
	return nil
}

func validSpec(s json.RawMessage) bool { return len(s) == 0 || json.Valid(s) }

// specOrNull is what is stored for a spec: JSON null when there is none.
func specOrNull(s json.RawMessage) json.RawMessage {
	if len(s) == 0 {
		return json.RawMessage("null")
	}
	return s
}
