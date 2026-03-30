package pipeline

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSLEEKR/cocoindex-go/pkg/store"
	"github.com/JSLEEKR/cocoindex-go/pkg/transform"
)

func makeTestSource(records []transform.Record) SourceFunc {
	return func() ([]transform.Record, error) {
		cp := make([]transform.Record, len(records))
		for i, r := range records {
			cp[i] = make(transform.Record)
			for k, v := range r {
				cp[i][k] = v
			}
		}
		return cp, nil
	}
}

func TestBuilderMinimal(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource([]transform.Record{{"id": "1"}})).
		Export("out", func(records []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p.Name() != "test" {
		t.Errorf("expected name 'test', got %q", p.Name())
	}
}

func TestBuilderNoStages(t *testing.T) {
	_, err := NewBuilder("test").Build()
	if err == nil {
		t.Fatal("expected error for empty pipeline")
	}
}

func TestBuilderNoSource(t *testing.T) {
	_, err := NewBuilder("test").
		Transform(transform.NewSplit("content", ",")).
		Build()
	if err == nil {
		t.Fatal("expected error when first stage is not source")
	}
}

func TestBuilderNilSource(t *testing.T) {
	_, err := NewBuilder("test").
		Source("src", nil).
		Build()
	if err == nil {
		t.Fatal("expected error for nil source function")
	}
}

func TestBuilderNilTransform(t *testing.T) {
	_, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Transform(nil).
		Build()
	if err == nil {
		t.Fatal("expected error for nil transform")
	}
}

func TestBuilderNilExport(t *testing.T) {
	_, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Export("out", nil).
		Build()
	if err == nil {
		t.Fatal("expected error for nil export")
	}
}

func TestBuilderCollectEmptyKey(t *testing.T) {
	_, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Collect("").
		Build()
	if err == nil {
		t.Fatal("expected error for empty collect key")
	}
}

func TestRunSourceOnly(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "data": "hello"},
		{"id": "2", "data": "world"},
	}
	var exported []transform.Record
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Export("out", func(recs []transform.Record) error {
			exported = recs
			return nil
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, err := p.Run()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.TotalRecords != 2 {
		t.Errorf("expected 2 total records, got %d", stats.TotalRecords)
	}
	if len(exported) != 2 {
		t.Errorf("expected 2 exported records, got %d", len(exported))
	}
}

func TestRunWithTransform(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "content": "Hello. World"},
	}
	var exported []transform.Record
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewSplit("content", ". ")).
		Export("out", func(recs []transform.Record) error {
			exported = recs
			return nil
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, err := p.Run()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Inserts == 0 {
		t.Error("expected at least 1 insert on first run")
	}
	if len(exported) < 2 {
		t.Errorf("expected at least 2 chunks, got %d", len(exported))
	}
}

func TestRunIncrementalSkip(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "content": "Hello. World"},
	}
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewSplit("content", ". ")).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// First run: should insert.
	stats1, _ := p.Run()
	if stats1.Inserts == 0 {
		t.Error("expected inserts on first run")
	}

	// Second run: should skip (same data).
	stats2, _ := p.Run()
	if stats2.Skips == 0 {
		t.Error("expected skips on second run with same data")
	}
}

func TestRunWithCollect(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "category": "A", "value": 10},
		{"id": "2", "category": "B", "value": 20},
		{"id": "3", "category": "A", "value": 30},
	}
	var exported []transform.Record
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Collect("category").
		Export("out", func(recs []transform.Record) error {
			exported = recs
			return nil
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, err := p.Run()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalRecords != 3 {
		t.Errorf("expected 3 total records, got %d", stats.TotalRecords)
	}
	if len(exported) != 3 {
		t.Errorf("expected 3 exported records, got %d", len(exported))
	}
}

func TestRunSourceError(t *testing.T) {
	p, err := NewBuilder("test").
		Source("bad", func() ([]transform.Record, error) {
			return nil, errors.New("source failed")
		}).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, err := p.Run()
	if err == nil {
		t.Fatal("expected error from source")
	}
	if len(stats.Errors) == 0 {
		t.Error("expected errors in stats")
	}
}

func TestRunExportError(t *testing.T) {
	records := []transform.Record{{"id": "1"}}
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Export("bad", func(recs []transform.Record) error {
			return errors.New("export failed")
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.Run()
	if err == nil {
		t.Fatal("expected error from export")
	}
}

func TestRunDoubleRun(t *testing.T) {
	records := []transform.Record{{"id": "1"}}
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// Run twice should work (not concurrent).
	_, err = p.Run()
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Run()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPipelineStatus(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	if p.GetStatus() != StatusIdle {
		t.Errorf("expected idle, got %s", p.GetStatus())
	}
	p.Run()
	if p.GetStatus() != StatusCompleted {
		t.Errorf("expected completed, got %s", p.GetStatus())
	}
}

func TestPipelineStatusString(t *testing.T) {
	tests := []struct {
		s    Status
		want string
	}{
		{StatusIdle, "idle"},
		{StatusRunning, "running"},
		{StatusCompleted, "completed"},
		{StatusFailed, "failed"},
		{Status(99), "unknown"},
	}
	for _, tc := range tests {
		if got := tc.s.String(); got != tc.want {
			t.Errorf("Status(%d).String() = %q, want %q", tc.s, got, tc.want)
		}
	}
}

func TestPipelineReset(t *testing.T) {
	records := []transform.Record{{"id": "1", "content": "hello"}}
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewSplit("content", " ")).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	p.Run()
	if p.Tracker().RowCount() == 0 {
		t.Error("expected tracked rows after run")
	}

	p.Reset()
	if p.Tracker().RowCount() != 0 {
		t.Error("expected 0 tracked rows after reset")
	}
	if p.GetStatus() != StatusIdle {
		t.Error("expected idle status after reset")
	}
}

func TestPipelineGraph(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Transform(transform.NewSplit("x", ",")).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	g := p.Graph()
	if g.NodeCount() != 3 {
		t.Errorf("expected 3 nodes, got %d", g.NodeCount())
	}
	if g.EdgeCount() != 2 {
		t.Errorf("expected 2 edges, got %d", g.EdgeCount())
	}
}

func TestPipelineStageCount(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if p.StageCount() != 2 {
		t.Errorf("expected 2 stages, got %d", p.StageCount())
	}
}

func TestPipelineStages(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Transform(transform.NewSplit("x", ",")).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stages := p.Stages()
	if len(stages) != 3 {
		t.Fatalf("expected 3 stages, got %d", len(stages))
	}
	if !strings.HasPrefix(stages[0], "source_") {
		t.Errorf("first stage should start with 'source_', got %q", stages[0])
	}
}

func TestPipelineWithStore(t *testing.T) {
	s := store.New(store.Options{})
	p, err := NewBuilder("test").
		WithStore(s).
		Source("src", makeTestSource([]transform.Record{{"id": "1", "category": "A"}})).
		Collect("category").
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if p.Store() != s {
		t.Error("expected same store instance")
	}
}

func TestPipelineLastRun(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource(nil)).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if !p.LastRun().IsZero() {
		t.Error("expected zero last run before first run")
	}
	p.Run()
	if p.LastRun().IsZero() {
		t.Error("expected non-zero last run after run")
	}
}

func TestRunStatsFields(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "content": "a. b. c"},
	}
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewSplit("content", ". ")).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, _ := p.Run()
	if stats.Duration < 0 {
		t.Error("expected non-negative duration")
	}
	if stats.StagesRun != 3 {
		t.Errorf("expected 3 stages run, got %d", stats.StagesRun)
	}
	if stats.StartTime.IsZero() || stats.EndTime.IsZero() {
		t.Error("expected non-zero start/end times")
	}
}

func TestPipelineWithMapTransform(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "name": "alice"},
		{"id": "2", "name": "bob"},
	}
	var exported []transform.Record
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewMap(func(r transform.Record) (transform.Record, error) {
			name, _ := r["name"].(string)
			r["name"] = strings.ToUpper(name)
			return r, nil
		})).
		Export("out", func(recs []transform.Record) error {
			exported = recs
			return nil
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.Run()
	if err != nil {
		t.Fatal(err)
	}
	if len(exported) != 2 {
		t.Fatalf("expected 2 exported records, got %d", len(exported))
	}
}

func TestPipelineWithFilterTransform(t *testing.T) {
	records := []transform.Record{
		{"id": "1", "score": 3},
		{"id": "2", "score": 8},
		{"id": "3", "score": 1},
	}
	var exported []transform.Record
	p, err := NewBuilder("test").
		Source("src", makeTestSource(records)).
		Transform(transform.NewFilter(func(r transform.Record) (bool, error) {
			score, _ := r["score"].(int)
			return score > 5, nil
		})).
		Export("out", func(recs []transform.Record) error {
			exported = recs
			return nil
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.Run()
	if err != nil {
		t.Fatal(err)
	}
	// First run: 2 non-matching filtered out + 1 matching
	// Plus the 2 unchanged ones still in current records
	if len(exported) < 1 {
		t.Error("expected at least 1 exported record")
	}
}

func TestPipelineEmptySource(t *testing.T) {
	p, err := NewBuilder("test").
		Source("src", makeTestSource([]transform.Record{})).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	stats, err := p.Run()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalRecords != 0 {
		t.Errorf("expected 0 records, got %d", stats.TotalRecords)
	}
}
