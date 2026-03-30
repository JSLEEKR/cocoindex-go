// Package pipeline provides a fluent builder API for defining data transformation
// pipelines. A pipeline is a DAG of operations (source, transform, collect, export)
// that processes data incrementally using hash-based change detection.
package pipeline

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/JSLEEKR/cocoindex-go/pkg/cdc"
	"github.com/JSLEEKR/cocoindex-go/pkg/dag"
	"github.com/JSLEEKR/cocoindex-go/pkg/store"
	"github.com/JSLEEKR/cocoindex-go/pkg/transform"
)

// SourceFunc is a function that produces data records.
// It is called each time the pipeline runs to fetch current data.
type SourceFunc func() ([]transform.Record, error)

// CollectFunc is a function that aggregates records by a key field.
type CollectFunc func(records []transform.Record) (map[string][]transform.Record, error)

// ExportFunc is a function that receives final records for output.
type ExportFunc func(records []transform.Record) error

// Stage represents a single stage in the pipeline.
type Stage struct {
	ID        string
	Kind      dag.NodeKind
	Source    SourceFunc
	Transform *transform.Transform
	Collect   CollectFunc
	Export    ExportFunc
	CollectKey string
}

// Pipeline is a configured data transformation pipeline.
type Pipeline struct {
	name   string
	stages []*Stage
	graph  *dag.Graph
	store  *store.Store
	tracker *cdc.Tracker

	mu     sync.Mutex
	status Status
	lastRun time.Time
}

// Status represents the current state of the pipeline.
type Status int

const (
	// StatusIdle means the pipeline is ready to run.
	StatusIdle Status = iota
	// StatusRunning means the pipeline is currently executing.
	StatusRunning
	// StatusCompleted means the last run completed successfully.
	StatusCompleted
	// StatusFailed means the last run failed.
	StatusFailed
)

// String returns the string representation of the status.
func (s Status) String() string {
	switch s {
	case StatusIdle:
		return "idle"
	case StatusRunning:
		return "running"
	case StatusCompleted:
		return "completed"
	case StatusFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// RunStats captures statistics from a pipeline execution.
type RunStats struct {
	StartTime    time.Time
	EndTime      time.Time
	Duration     time.Duration
	TotalRecords int
	Inserts      int
	Updates      int
	Deletes      int
	Skips        int
	Reprocesses  int
	StagesRun    int
	Errors       []string
}

// Builder provides a fluent API for constructing pipelines.
type Builder struct {
	name      string
	stages    []*Stage
	store     *store.Store
	stageIdx  int
	lastStage string
	errs      []error
}

// NewBuilder creates a new pipeline builder with the given name.
func NewBuilder(name string) *Builder {
	return &Builder{
		name:  name,
		store: store.New(store.Options{}),
	}
}

// WithStore sets the backing store for the pipeline.
func (b *Builder) WithStore(s *store.Store) *Builder {
	b.store = s
	return b
}

// Source adds a data source stage to the pipeline.
func (b *Builder) Source(name string, fn SourceFunc) *Builder {
	if fn == nil {
		b.errs = append(b.errs, errors.New("source function cannot be nil"))
		return b
	}
	id := fmt.Sprintf("source_%d_%s", b.stageIdx, name)
	b.stages = append(b.stages, &Stage{
		ID:     id,
		Kind:   dag.NodeSource,
		Source: fn,
	})
	b.lastStage = id
	b.stageIdx++
	return b
}

// Transform adds a transformation stage to the pipeline.
func (b *Builder) Transform(t *transform.Transform) *Builder {
	if t == nil {
		b.errs = append(b.errs, errors.New("transform cannot be nil"))
		return b
	}
	id := fmt.Sprintf("transform_%d_%s", b.stageIdx, t.Name)
	b.stages = append(b.stages, &Stage{
		ID:        id,
		Kind:      dag.NodeTransform,
		Transform: t,
	})
	b.lastStage = id
	b.stageIdx++
	return b
}

// Collect adds a collection stage that groups records by a key field.
func (b *Builder) Collect(keyField string) *Builder {
	if keyField == "" {
		b.errs = append(b.errs, errors.New("collect key field cannot be empty"))
		return b
	}
	id := fmt.Sprintf("collect_%d_%s", b.stageIdx, keyField)
	b.stages = append(b.stages, &Stage{
		ID:         id,
		Kind:       dag.NodeCollect,
		CollectKey: keyField,
		Collect: func(records []transform.Record) (map[string][]transform.Record, error) {
			groups := make(map[string][]transform.Record)
			for _, rec := range records {
				val, ok := rec[keyField]
				if !ok {
					continue
				}
				key := fmt.Sprintf("%v", val)
				groups[key] = append(groups[key], rec)
			}
			return groups, nil
		},
	})
	b.lastStage = id
	b.stageIdx++
	return b
}

// Export adds an export stage that writes records to an external destination.
func (b *Builder) Export(name string, fn ExportFunc) *Builder {
	if fn == nil {
		b.errs = append(b.errs, errors.New("export function cannot be nil"))
		return b
	}
	id := fmt.Sprintf("export_%d_%s", b.stageIdx, name)
	b.stages = append(b.stages, &Stage{
		ID:     id,
		Kind:   dag.NodeExport,
		Export: fn,
	})
	b.lastStage = id
	b.stageIdx++
	return b
}

// Build validates and constructs the pipeline.
func (b *Builder) Build() (*Pipeline, error) {
	if len(b.errs) > 0 {
		return nil, fmt.Errorf("builder errors: %v", b.errs)
	}
	if len(b.stages) == 0 {
		return nil, errors.New("pipeline must have at least one stage")
	}
	if b.stages[0].Kind != dag.NodeSource {
		return nil, errors.New("pipeline must start with a source stage")
	}

	// Build the DAG.
	g := dag.New()
	for _, s := range b.stages {
		err := g.AddNode(&dag.Node{
			ID:   dag.NodeID(s.ID),
			Kind: s.Kind,
			Name: s.ID,
		})
		if err != nil {
			return nil, fmt.Errorf("add node %q: %w", s.ID, err)
		}
	}

	// Connect stages sequentially.
	for i := 1; i < len(b.stages); i++ {
		err := g.AddEdge(dag.NodeID(b.stages[i-1].ID), dag.NodeID(b.stages[i].ID))
		if err != nil {
			return nil, fmt.Errorf("add edge: %w", err)
		}
	}

	if err := g.Validate(); err != nil {
		return nil, fmt.Errorf("invalid pipeline graph: %w", err)
	}

	return &Pipeline{
		name:    b.name,
		stages:  b.stages,
		graph:   g,
		store:   b.store,
		tracker: cdc.NewTracker(),
		status:  StatusIdle,
	}, nil
}

// Name returns the pipeline name.
func (p *Pipeline) Name() string {
	return p.name
}

// Graph returns the underlying DAG.
func (p *Pipeline) Graph() *dag.Graph {
	return p.graph
}

// Status returns the current pipeline status.
func (p *Pipeline) GetStatus() Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.status
}

// LastRun returns the time of the last pipeline run.
func (p *Pipeline) LastRun() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastRun
}

// Tracker returns the CDC tracker.
func (p *Pipeline) Tracker() *cdc.Tracker {
	return p.tracker
}

// Store returns the backing store.
func (p *Pipeline) Store() *store.Store {
	return p.store
}

// Run executes the pipeline, processing data through all stages.
// It uses change detection to skip unchanged data.
func (p *Pipeline) Run() (*RunStats, error) {
	p.mu.Lock()
	if p.status == StatusRunning {
		p.mu.Unlock()
		return nil, errors.New("pipeline is already running")
	}
	p.status = StatusRunning
	p.mu.Unlock()

	stats := &RunStats{
		StartTime: time.Now(),
	}

	defer func() {
		stats.EndTime = time.Now()
		stats.Duration = stats.EndTime.Sub(stats.StartTime)
		p.mu.Lock()
		p.lastRun = stats.StartTime
		if len(stats.Errors) > 0 {
			p.status = StatusFailed
		} else {
			p.status = StatusCompleted
		}
		p.mu.Unlock()
	}()

	// Execute stages in topological order.
	sorted, err := p.graph.TopologicalSort()
	if err != nil {
		stats.Errors = append(stats.Errors, err.Error())
		return stats, err
	}

	var currentRecords []transform.Record
	ordinal := uint64(time.Now().UnixNano())

	for _, node := range sorted {
		stage := p.findStage(string(node.ID))
		if stage == nil {
			continue
		}
		stats.StagesRun++

		switch stage.Kind {
		case dag.NodeSource:
			records, err := stage.Source()
			if err != nil {
				stats.Errors = append(stats.Errors, fmt.Sprintf("source %s: %s", stage.ID, err))
				return stats, fmt.Errorf("source %s: %w", stage.ID, err)
			}
			currentRecords = records
			stats.TotalRecords = len(records)

		case dag.NodeTransform:
			if stage.Transform == nil {
				continue
			}
			// Apply change detection before transform.
			var toProcess []transform.Record
			var unchanged []transform.Record

			for _, rec := range currentRecords {
				key := recordKey(rec)
				fp := cdc.ComputeFingerprint(rec)
				logicFP := cdc.ComputeFingerprint(stage.Transform.Name)
				evt := p.tracker.DetectChange(key, fp, logicFP, ordinal)

				switch evt.Kind {
				case cdc.ChangeNone:
					stats.Skips++
					unchanged = append(unchanged, rec)
				case cdc.ChangeInsert:
					stats.Inserts++
					toProcess = append(toProcess, rec)
				case cdc.ChangeUpdate:
					stats.Updates++
					toProcess = append(toProcess, rec)
				case cdc.ChangeReprocess:
					stats.Reprocesses++
					toProcess = append(toProcess, rec)
				case cdc.ChangeDelete:
					stats.Deletes++
				}
			}

			if len(toProcess) > 0 {
				transformed, err := stage.Transform.Apply(toProcess)
				if err != nil {
					stats.Errors = append(stats.Errors, fmt.Sprintf("transform %s: %s", stage.ID, err))
					return stats, fmt.Errorf("transform %s: %w", stage.ID, err)
				}
				currentRecords = append(transformed, unchanged...)
			}

		case dag.NodeCollect:
			if stage.Collect == nil {
				continue
			}
			groups, err := stage.Collect(currentRecords)
			if err != nil {
				stats.Errors = append(stats.Errors, fmt.Sprintf("collect %s: %s", stage.ID, err))
				return stats, fmt.Errorf("collect %s: %w", stage.ID, err)
			}
			// Store collected groups and flatten back to records.
			p.store.EnsureCollection(stage.CollectKey)
			var flattened []transform.Record
			for key, recs := range groups {
				val := make(map[string]interface{})
				val["records"] = recs
				val["count"] = len(recs)
				hash := cdc.ComputeFingerprint(recs).String()
				_ = p.store.Upsert(stage.CollectKey, key, val, hash)
				flattened = append(flattened, recs...)
			}
			currentRecords = flattened

		case dag.NodeExport:
			if stage.Export == nil {
				continue
			}
			if err := stage.Export(currentRecords); err != nil {
				stats.Errors = append(stats.Errors, fmt.Sprintf("export %s: %s", stage.ID, err))
				return stats, fmt.Errorf("export %s: %w", stage.ID, err)
			}
		}
	}

	// Detect deletions: find keys in tracker that are no longer in current data.
	if len(currentRecords) > 0 {
		var currentKeys []string
		for _, rec := range currentRecords {
			currentKeys = append(currentKeys, recordKey(rec))
		}
		delEvents := p.tracker.DetectDeletions(currentKeys)
		stats.Deletes += len(delEvents)
	}

	return stats, nil
}

// Reset clears all pipeline state (tracker and store).
func (p *Pipeline) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tracker.Reset()
	p.store.Clear()
	p.status = StatusIdle
	p.lastRun = time.Time{}
}

// StageCount returns the number of stages in the pipeline.
func (p *Pipeline) StageCount() int {
	return len(p.stages)
}

// Stages returns a copy of the stage IDs.
func (p *Pipeline) Stages() []string {
	ids := make([]string, len(p.stages))
	for i, s := range p.stages {
		ids[i] = s.ID
	}
	return ids
}

func (p *Pipeline) findStage(id string) *Stage {
	for _, s := range p.stages {
		if s.ID == id {
			return s
		}
	}
	return nil
}

// recordKey generates a deterministic key for a record.
func recordKey(rec transform.Record) string {
	// Use "key" or "id" field if present.
	if key, ok := rec["key"]; ok {
		return fmt.Sprintf("%v", key)
	}
	if id, ok := rec["id"]; ok {
		return fmt.Sprintf("%v", id)
	}
	// Fall back to content hash.
	return cdc.ComputeFingerprint(rec).Short()
}
