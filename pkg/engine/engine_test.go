package engine

import (
	"testing"

	"github.com/JSLEEKR/cocoindex-go/pkg/pipeline"
	"github.com/JSLEEKR/cocoindex-go/pkg/store"
	"github.com/JSLEEKR/cocoindex-go/pkg/transform"
)

func makeTestPipeline(name string) *pipeline.Pipeline {
	p, _ := pipeline.NewBuilder(name).
		Source("src", func() ([]transform.Record, error) {
			return []transform.Record{
				{"id": "1", "data": "hello"},
			}, nil
		}).
		Export("out", func(recs []transform.Record) error { return nil }).
		Build()
	return p
}

func TestNewEngine(t *testing.T) {
	eng := New(nil)
	if eng == nil {
		t.Fatal("expected non-nil engine")
	}
	if eng.PipelineCount() != 0 {
		t.Error("expected 0 pipelines")
	}
}

func TestNewEngineWithStore(t *testing.T) {
	s := store.New(store.Options{})
	eng := New(s)
	if eng.Store() != s {
		t.Error("expected same store instance")
	}
}

func TestRegister(t *testing.T) {
	eng := New(nil)
	p := makeTestPipeline("test")
	err := eng.Register(p)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if eng.PipelineCount() != 1 {
		t.Error("expected 1 pipeline")
	}
}

func TestRegisterDuplicate(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))
	err := eng.Register(makeTestPipeline("test"))
	if err == nil {
		t.Fatal("expected error for duplicate registration")
	}
}

func TestRegisterNil(t *testing.T) {
	eng := New(nil)
	err := eng.Register(nil)
	if err == nil {
		t.Fatal("expected error for nil pipeline")
	}
}

func TestUnregister(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))
	err := eng.Unregister("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if eng.PipelineCount() != 0 {
		t.Error("expected 0 pipelines after unregister")
	}
}

func TestUnregisterNotFound(t *testing.T) {
	eng := New(nil)
	err := eng.Unregister("missing")
	if err == nil {
		t.Fatal("expected error for missing pipeline")
	}
}

func TestGet(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))

	p, err := eng.Get("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p.Name() != "test" {
		t.Errorf("expected name 'test', got %q", p.Name())
	}
}

func TestGetNotFound(t *testing.T) {
	eng := New(nil)
	_, err := eng.Get("missing")
	if err == nil {
		t.Fatal("expected error for missing pipeline")
	}
}

func TestRun(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))

	stats, err := eng.Run("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.TotalRecords != 1 {
		t.Errorf("expected 1 record, got %d", stats.TotalRecords)
	}
}

func TestRunNotFound(t *testing.T) {
	eng := New(nil)
	_, err := eng.Run("missing")
	if err == nil {
		t.Fatal("expected error for missing pipeline")
	}
}

func TestRunAll(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("a"))
	_ = eng.Register(makeTestPipeline("b"))

	results, err := eng.RunAll()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("expected 2 results, got %d", len(results))
	}
	if results["a"] == nil || results["b"] == nil {
		t.Error("expected results for both pipelines")
	}
}

func TestReset(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))
	eng.Run("test")

	err := eng.Reset("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResetNotFound(t *testing.T) {
	eng := New(nil)
	err := eng.Reset("missing")
	if err == nil {
		t.Fatal("expected error for missing pipeline")
	}
}

func TestResetAll(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("a"))
	_ = eng.Register(makeTestPipeline("b"))
	eng.RunAll()
	eng.ResetAll()
	// Should not error.
}

func TestList(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("b"))
	_ = eng.Register(makeTestPipeline("a"))

	infos := eng.List()
	if len(infos) != 2 {
		t.Fatalf("expected 2 infos, got %d", len(infos))
	}
	// Should be sorted.
	if infos[0].Name != "a" || infos[1].Name != "b" {
		t.Error("infos not sorted by name")
	}
}

func TestListEmpty(t *testing.T) {
	eng := New(nil)
	infos := eng.List()
	if len(infos) != 0 {
		t.Error("expected empty list")
	}
}

func TestStatus(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))

	info, err := eng.Status("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if info.Name != "test" {
		t.Errorf("expected name 'test', got %q", info.Name)
	}
	if info.Status != "idle" {
		t.Errorf("expected status 'idle', got %q", info.Status)
	}
}

func TestStatusNotFound(t *testing.T) {
	eng := New(nil)
	_, err := eng.Status("missing")
	if err == nil {
		t.Fatal("expected error for missing pipeline")
	}
}

func TestStatusAfterRun(t *testing.T) {
	eng := New(nil)
	_ = eng.Register(makeTestPipeline("test"))
	eng.Run("test")

	info, _ := eng.Status("test")
	if info.Status != "completed" {
		t.Errorf("expected status 'completed', got %q", info.Status)
	}
	if info.Stages != 2 {
		t.Errorf("expected 2 stages, got %d", info.Stages)
	}
}

func TestPipelineCount(t *testing.T) {
	eng := New(nil)
	if eng.PipelineCount() != 0 {
		t.Error("expected 0")
	}
	_ = eng.Register(makeTestPipeline("a"))
	if eng.PipelineCount() != 1 {
		t.Error("expected 1")
	}
	_ = eng.Register(makeTestPipeline("b"))
	if eng.PipelineCount() != 2 {
		t.Error("expected 2")
	}
}

func TestSaveAndLoad(t *testing.T) {
	dir := t.TempDir()
	s := store.New(store.Options{PersistPath: dir + "/engine.json"})
	eng := New(s)

	err := eng.Save()
	if err != nil {
		t.Fatalf("save error: %v", err)
	}
	err = eng.Load()
	if err != nil {
		t.Fatalf("load error: %v", err)
	}
}

func TestMultiplePipelines(t *testing.T) {
	eng := New(nil)
	for i := 0; i < 10; i++ {
		name := string(rune('a' + i))
		_ = eng.Register(makeTestPipeline(name))
	}
	if eng.PipelineCount() != 10 {
		t.Errorf("expected 10 pipelines, got %d", eng.PipelineCount())
	}

	results, err := eng.RunAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 10 {
		t.Errorf("expected 10 results, got %d", len(results))
	}
}
