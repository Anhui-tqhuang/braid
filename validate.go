package braid

import (
	"encoding/json"
	"errors"
	"fmt"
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
