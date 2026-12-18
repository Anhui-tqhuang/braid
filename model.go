package braid

import "encoding/json"

// NodeKey names a node: its kind and a name unique within the kind, in its
// instance or, for a shared node, among all shared nodes.
type NodeKey struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (k NodeKey) String() string { return k.Kind + "/" + k.Name }

// Node is one desired node.
type Node struct {
	Kind string
	Name string
	Spec json.RawMessage
	// Shared puts the node among the shared nodes instead of in the
	// instance. It is created if absent, may be used by several instances,
	// keeps the spec it was created with, and is deleted only after
	// ReleaseShared, once no instance uses it.
	Shared bool
}

// Key returns the node's key.
func (n Node) Key() NodeKey { return NodeKey{Kind: n.Kind, Name: n.Name} }

// Edge is one desired edge, from one node of the instance to another. An
// edge is identified by its kind and its two nodes: changing either node is
// removing one edge and adding another.
type Edge struct {
	Kind     string
	From, To NodeKey
	Spec     json.RawMessage
}

// Desired is the whole desired state of one instance.
type Desired struct {
	Nodes []Node
	Edges []Edge
}
