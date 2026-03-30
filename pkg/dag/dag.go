// Package dag implements a directed acyclic graph for data transformation pipelines.
// Nodes represent operations (source, transform, collect, export) and edges represent
// data flow between them. The DAG supports topological sorting for execution ordering.
package dag

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

// NodeID uniquely identifies a node within a DAG.
type NodeID string

// NodeKind indicates the type of operation a node performs.
type NodeKind int

const (
	// NodeSource represents a data source node.
	NodeSource NodeKind = iota
	// NodeTransform represents a transformation node.
	NodeTransform
	// NodeForEach represents a per-row iteration node.
	NodeForEach
	// NodeCollect represents an aggregation/collection node.
	NodeCollect
	// NodeExport represents an output/export node.
	NodeExport
)

// String returns the string representation of a NodeKind.
func (k NodeKind) String() string {
	switch k {
	case NodeSource:
		return "source"
	case NodeTransform:
		return "transform"
	case NodeForEach:
		return "foreach"
	case NodeCollect:
		return "collect"
	case NodeExport:
		return "export"
	default:
		return "unknown"
	}
}

// Node represents a single operation in the DAG.
type Node struct {
	ID       NodeID
	Kind     NodeKind
	Name     string
	Metadata map[string]interface{}
}

// Edge represents a directed data flow connection between two nodes.
type Edge struct {
	From NodeID
	To   NodeID
}

// Graph represents a directed acyclic graph of data transformation operations.
type Graph struct {
	mu       sync.RWMutex
	nodes    map[NodeID]*Node
	edges    []Edge
	children map[NodeID][]NodeID
	parents  map[NodeID][]NodeID
}

// New creates a new empty DAG.
func New() *Graph {
	return &Graph{
		nodes:    make(map[NodeID]*Node),
		children: make(map[NodeID][]NodeID),
		parents:  make(map[NodeID][]NodeID),
	}
}

// AddNode adds a node to the graph. Returns an error if the node ID already exists.
func (g *Graph) AddNode(node *Node) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if node == nil {
		return errors.New("node cannot be nil")
	}
	if node.ID == "" {
		return errors.New("node ID cannot be empty")
	}
	if _, exists := g.nodes[node.ID]; exists {
		return fmt.Errorf("node %q already exists", node.ID)
	}
	g.nodes[node.ID] = node
	return nil
}

// AddEdge adds a directed edge from one node to another.
// Returns an error if either node does not exist or if adding the edge would create a cycle.
func (g *Graph) AddEdge(from, to NodeID) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, ok := g.nodes[from]; !ok {
		return fmt.Errorf("source node %q not found", from)
	}
	if _, ok := g.nodes[to]; !ok {
		return fmt.Errorf("target node %q not found", to)
	}

	// Check for duplicate edge.
	for _, e := range g.edges {
		if e.From == from && e.To == to {
			return fmt.Errorf("edge from %q to %q already exists", from, to)
		}
	}

	// Temporarily add and check for cycles.
	g.children[from] = append(g.children[from], to)
	g.parents[to] = append(g.parents[to], from)

	if g.hasCycleLocked() {
		// Roll back.
		g.children[from] = g.children[from][:len(g.children[from])-1]
		g.parents[to] = g.parents[to][:len(g.parents[to])-1]
		return fmt.Errorf("adding edge from %q to %q would create a cycle", from, to)
	}

	g.edges = append(g.edges, Edge{From: from, To: to})
	return nil
}

// GetNode returns the node with the given ID, or nil if not found.
func (g *Graph) GetNode(id NodeID) *Node {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.nodes[id]
}

// Nodes returns all nodes in the graph, sorted by ID for deterministic output.
func (g *Graph) Nodes() []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	result := make([]*Node, 0, len(g.nodes))
	for _, n := range g.nodes {
		result = append(result, n)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

// Edges returns all edges in the graph.
func (g *Graph) Edges() []Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]Edge, len(g.edges))
	copy(out, g.edges)
	return out
}

// Children returns the direct downstream nodes of the given node.
func (g *Graph) Children(id NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]NodeID, len(g.children[id]))
	copy(out, g.children[id])
	return out
}

// Parents returns the direct upstream nodes of the given node.
func (g *Graph) Parents(id NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]NodeID, len(g.parents[id]))
	copy(out, g.parents[id])
	return out
}

// NodeCount returns the number of nodes in the graph.
func (g *Graph) NodeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.nodes)
}

// EdgeCount returns the number of edges in the graph.
func (g *Graph) EdgeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.edges)
}

// Sources returns all nodes with no parents (root nodes).
func (g *Graph) Sources() []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	var result []*Node
	for id, node := range g.nodes {
		if len(g.parents[id]) == 0 {
			result = append(result, node)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

// Sinks returns all nodes with no children (leaf nodes).
func (g *Graph) Sinks() []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	var result []*Node
	for id, node := range g.nodes {
		if len(g.children[id]) == 0 {
			result = append(result, node)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

// TopologicalSort returns nodes in topological order (Kahn's algorithm).
// Returns an error if the graph contains a cycle (should not happen if AddEdge is used).
func (g *Graph) TopologicalSort() ([]*Node, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	inDegree := make(map[NodeID]int)
	for id := range g.nodes {
		inDegree[id] = len(g.parents[id])
	}

	// Collect nodes with zero in-degree, sorted for determinism.
	var queue []NodeID
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}
	sort.Slice(queue, func(i, j int) bool {
		return queue[i] < queue[j]
	})

	var result []*Node
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		result = append(result, g.nodes[id])

		children := make([]NodeID, len(g.children[id]))
		copy(children, g.children[id])
		sort.Slice(children, func(i, j int) bool {
			return children[i] < children[j]
		})

		for _, child := range children {
			inDegree[child]--
			if inDegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if len(result) != len(g.nodes) {
		return nil, errors.New("graph contains a cycle")
	}
	return result, nil
}

// RemoveNode removes a node and all associated edges from the graph.
func (g *Graph) RemoveNode(id NodeID) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, ok := g.nodes[id]; !ok {
		return fmt.Errorf("node %q not found", id)
	}

	// Remove all edges involving this node.
	var remaining []Edge
	for _, e := range g.edges {
		if e.From == id || e.To == id {
			continue
		}
		remaining = append(remaining, e)
	}
	g.edges = remaining

	// Clean up adjacency.
	for _, child := range g.children[id] {
		g.parents[child] = removeID(g.parents[child], id)
	}
	for _, parent := range g.parents[id] {
		g.children[parent] = removeID(g.children[parent], id)
	}
	delete(g.children, id)
	delete(g.parents, id)
	delete(g.nodes, id)
	return nil
}

// Validate checks that the graph is well-formed: no cycles, all edges reference existing nodes.
func (g *Graph) Validate() error {
	g.mu.RLock()
	defer g.mu.RUnlock()

	for _, e := range g.edges {
		if _, ok := g.nodes[e.From]; !ok {
			return fmt.Errorf("edge references missing source node %q", e.From)
		}
		if _, ok := g.nodes[e.To]; !ok {
			return fmt.Errorf("edge references missing target node %q", e.To)
		}
	}
	if g.hasCycleLocked() {
		return errors.New("graph contains a cycle")
	}
	return nil
}

// hasCycleLocked performs a DFS cycle detection. Must be called with lock held.
func (g *Graph) hasCycleLocked() bool {
	visited := make(map[NodeID]bool)
	recStack := make(map[NodeID]bool)

	for id := range g.nodes {
		if !visited[id] {
			if g.dfsCycle(id, visited, recStack) {
				return true
			}
		}
	}
	return false
}

func (g *Graph) dfsCycle(id NodeID, visited, recStack map[NodeID]bool) bool {
	visited[id] = true
	recStack[id] = true

	for _, child := range g.children[id] {
		if !visited[child] {
			if g.dfsCycle(child, visited, recStack) {
				return true
			}
		} else if recStack[child] {
			return true
		}
	}

	recStack[id] = false
	return false
}

func removeID(slice []NodeID, id NodeID) []NodeID {
	var result []NodeID
	for _, s := range slice {
		if s != id {
			result = append(result, s)
		}
	}
	return result
}
