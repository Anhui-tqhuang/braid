// Package braid is a graph reconciler built on eddy. A caller declares the
// whole desired state of an instance, a set of typed nodes and typed edges,
// with Apply. braid stores it with a generation, diffs it against what it
// recorded, orders the work by reference (an element after the nodes it
// references, an edge after its two nodes; removal in reverse), and calls
// the registered drivers
// until the recorded state matches. A referenced node's outputs reach the
// driver of every element that references it, which is ensured again when
// they change. Status is kept per node and edge, rolled
// up to an instance phase, and can be followed with Watch.
//
// braid knows nothing about what nodes are: its only concepts are instance,
// node, edge, kind, driver and status.
package braid
