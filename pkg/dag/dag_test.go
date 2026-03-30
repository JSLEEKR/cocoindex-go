package dag

import (
	"fmt"
	"testing"
)

func TestNewGraph(t *testing.T) {
	g := New()
	if g == nil {
		t.Fatal("expected non-nil graph")
	}
	if g.NodeCount() != 0 {
		t.Errorf("expected 0 nodes, got %d", g.NodeCount())
	}
	if g.EdgeCount() != 0 {
		t.Errorf("expected 0 edges, got %d", g.EdgeCount())
	}
}

func TestAddNode(t *testing.T) {
	g := New()
	err := g.AddNode(&Node{ID: "a", Kind: NodeSource, Name: "source"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g.NodeCount() != 1 {
		t.Errorf("expected 1 node, got %d", g.NodeCount())
	}
}

func TestAddNodeDuplicate(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	err := g.AddNode(&Node{ID: "a", Kind: NodeTransform})
	if err == nil {
		t.Fatal("expected error for duplicate node")
	}
}

func TestAddNodeNil(t *testing.T) {
	g := New()
	err := g.AddNode(nil)
	if err == nil {
		t.Fatal("expected error for nil node")
	}
}

func TestAddNodeEmptyID(t *testing.T) {
	g := New()
	err := g.AddNode(&Node{ID: "", Kind: NodeSource})
	if err == nil {
		t.Fatal("expected error for empty ID")
	}
}

func TestAddEdge(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	err := g.AddEdge("a", "b")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g.EdgeCount() != 1 {
		t.Errorf("expected 1 edge, got %d", g.EdgeCount())
	}
}

func TestAddEdgeMissingNode(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	err := g.AddEdge("a", "missing")
	if err == nil {
		t.Fatal("expected error for missing target node")
	}
	err = g.AddEdge("missing", "a")
	if err == nil {
		t.Fatal("expected error for missing source node")
	}
}

func TestAddEdgeDuplicate(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddEdge("a", "b")
	err := g.AddEdge("a", "b")
	if err == nil {
		t.Fatal("expected error for duplicate edge")
	}
}

func TestAddEdgeCycle(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("b", "c")
	err := g.AddEdge("c", "a")
	if err == nil {
		t.Fatal("expected error for cycle")
	}
	// Verify edge was not added.
	if g.EdgeCount() != 2 {
		t.Errorf("expected 2 edges after cycle rejection, got %d", g.EdgeCount())
	}
}

func TestSelfLoop(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	err := g.AddEdge("a", "a")
	if err == nil {
		t.Fatal("expected error for self-loop")
	}
}

func TestGetNode(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource, Name: "src"})
	n := g.GetNode("a")
	if n == nil {
		t.Fatal("expected non-nil node")
	}
	if n.Name != "src" {
		t.Errorf("expected name 'src', got %q", n.Name)
	}
	if g.GetNode("missing") != nil {
		t.Error("expected nil for missing node")
	}
}

func TestNodes(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	nodes := g.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
	// Should be sorted by ID.
	if nodes[0].ID != "a" || nodes[1].ID != "b" {
		t.Error("nodes not sorted by ID")
	}
}

func TestChildrenAndParents(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("a", "c")

	children := g.Children("a")
	if len(children) != 2 {
		t.Errorf("expected 2 children, got %d", len(children))
	}
	parents := g.Parents("b")
	if len(parents) != 1 || parents[0] != "a" {
		t.Errorf("expected parent 'a', got %v", parents)
	}
}

func TestSources(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddEdge("a", "b")

	sources := g.Sources()
	if len(sources) != 1 || sources[0].ID != "a" {
		t.Errorf("expected source 'a', got %v", sources)
	}
}

func TestSinks(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeExport})
	_ = g.AddEdge("a", "b")

	sinks := g.Sinks()
	if len(sinks) != 1 || sinks[0].ID != "b" {
		t.Errorf("expected sink 'b', got %v", sinks)
	}
}

func TestTopologicalSort(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("b", "c")

	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sorted) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(sorted))
	}
	// a must come before b, b before c.
	idxA, idxB, idxC := -1, -1, -1
	for i, n := range sorted {
		switch n.ID {
		case "a":
			idxA = i
		case "b":
			idxB = i
		case "c":
			idxC = i
		}
	}
	if idxA >= idxB || idxB >= idxC {
		t.Errorf("incorrect topological order: a=%d, b=%d, c=%d", idxA, idxB, idxC)
	}
}

func TestTopologicalSortDiamond(t *testing.T) {
	// Diamond: a -> b, a -> c, b -> d, c -> d
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "d", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("a", "c")
	_ = g.AddEdge("b", "d")
	_ = g.AddEdge("c", "d")

	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sorted) != 4 {
		t.Fatalf("expected 4 nodes, got %d", len(sorted))
	}
	// a must be first, d must be last.
	if sorted[0].ID != "a" {
		t.Errorf("expected first node 'a', got %q", sorted[0].ID)
	}
	if sorted[3].ID != "d" {
		t.Errorf("expected last node 'd', got %q", sorted[3].ID)
	}
}

func TestTopologicalSortSingleNode(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sorted) != 1 || sorted[0].ID != "a" {
		t.Errorf("expected single node 'a'")
	}
}

func TestTopologicalSortDisconnected(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeSource})
	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sorted) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(sorted))
	}
}

func TestRemoveNode(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("b", "c")

	err := g.RemoveNode("b")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g.NodeCount() != 2 {
		t.Errorf("expected 2 nodes, got %d", g.NodeCount())
	}
	if g.EdgeCount() != 0 {
		t.Errorf("expected 0 edges, got %d", g.EdgeCount())
	}
}

func TestRemoveNodeNotFound(t *testing.T) {
	g := New()
	err := g.RemoveNode("missing")
	if err == nil {
		t.Fatal("expected error for missing node")
	}
}

func TestValidate(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	if err := g.Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestEdges(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddEdge("a", "b")
	edges := g.Edges()
	if len(edges) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(edges))
	}
	if edges[0].From != "a" || edges[0].To != "b" {
		t.Errorf("unexpected edge: %v", edges[0])
	}
}

func TestNodeKindString(t *testing.T) {
	tests := []struct {
		kind NodeKind
		want string
	}{
		{NodeSource, "source"},
		{NodeTransform, "transform"},
		{NodeForEach, "foreach"},
		{NodeCollect, "collect"},
		{NodeExport, "export"},
		{NodeKind(99), "unknown"},
	}
	for _, tc := range tests {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("NodeKind(%d).String() = %q, want %q", tc.kind, got, tc.want)
		}
	}
}

func TestLargeDAG(t *testing.T) {
	g := New()
	// Create a chain of 100 nodes.
	for i := 0; i < 100; i++ {
		id := NodeID(fmt.Sprintf("n%03d", i))
		_ = g.AddNode(&Node{ID: id, Kind: NodeTransform})
	}
	for i := 0; i < 99; i++ {
		from := NodeID(fmt.Sprintf("n%03d", i))
		to := NodeID(fmt.Sprintf("n%03d", i+1))
		_ = g.AddEdge(from, to)
	}
	if g.NodeCount() != 100 {
		t.Errorf("expected 100 nodes, got %d", g.NodeCount())
	}
	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sorted) != 100 {
		t.Fatalf("expected 100 sorted nodes, got %d", len(sorted))
	}
	// First should be n000, last should be n099.
	if sorted[0].ID != "n000" {
		t.Errorf("expected first node 'n000', got %q", sorted[0].ID)
	}
	if sorted[99].ID != "n099" {
		t.Errorf("expected last node 'n099', got %q", sorted[99].ID)
	}
}

func TestRemoveNodeEdgeCleanup(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddEdge("a", "b")
	_ = g.AddEdge("b", "c")

	_ = g.RemoveNode("b")

	// After removing b, a should have no children, c should have no parents.
	if len(g.Children("a")) != 0 {
		t.Error("expected a to have no children after removing b")
	}
	if len(g.Parents("c")) != 0 {
		t.Error("expected c to have no parents after removing b")
	}
}

func TestNodeMetadata(t *testing.T) {
	g := New()
	_ = g.AddNode(&Node{
		ID:   "a",
		Kind: NodeSource,
		Name: "test",
		Metadata: map[string]interface{}{
			"format": "csv",
			"rows":   100,
		},
	})
	n := g.GetNode("a")
	if n.Metadata["format"] != "csv" {
		t.Errorf("expected metadata format=csv, got %v", n.Metadata["format"])
	}
	if n.Metadata["rows"] != 100 {
		t.Errorf("expected metadata rows=100, got %v", n.Metadata["rows"])
	}
}

func TestWideDiamond(t *testing.T) {
	// a -> b1, b2, b3 -> c
	g := New()
	_ = g.AddNode(&Node{ID: "a", Kind: NodeSource})
	_ = g.AddNode(&Node{ID: "b1", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "b2", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "b3", Kind: NodeTransform})
	_ = g.AddNode(&Node{ID: "c", Kind: NodeExport})
	_ = g.AddEdge("a", "b1")
	_ = g.AddEdge("a", "b2")
	_ = g.AddEdge("a", "b3")
	_ = g.AddEdge("b1", "c")
	_ = g.AddEdge("b2", "c")
	_ = g.AddEdge("b3", "c")

	sorted, err := g.TopologicalSort()
	if err != nil {
		t.Fatal(err)
	}
	if sorted[0].ID != "a" {
		t.Errorf("expected first node 'a', got %q", sorted[0].ID)
	}
	if sorted[4].ID != "c" {
		t.Errorf("expected last node 'c', got %q", sorted[4].ID)
	}
}
