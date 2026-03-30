// Package engine provides the top-level API for managing and running pipelines.
// It acts as a registry of named pipelines, handles state persistence,
// and provides the interface consumed by the CLI.
package engine

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/JSLEEKR/cocoindex-go/pkg/pipeline"
	"github.com/JSLEEKR/cocoindex-go/pkg/store"
)

// Engine manages a collection of named pipelines.
type Engine struct {
	mu        sync.RWMutex
	pipelines map[string]*pipeline.Pipeline
	store     *store.Store
}

// PipelineInfo describes a registered pipeline.
type PipelineInfo struct {
	Name       string
	Status     string
	Stages     int
	LastRun    time.Time
	TrackedRows int
}

// New creates a new engine with the given store.
func New(s *store.Store) *Engine {
	if s == nil {
		s = store.New(store.Options{})
	}
	return &Engine{
		pipelines: make(map[string]*pipeline.Pipeline),
		store:     s,
	}
}

// Register adds a pipeline to the engine.
func (e *Engine) Register(p *pipeline.Pipeline) error {
	if p == nil {
		return errors.New("pipeline cannot be nil")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	name := p.Name()
	if _, exists := e.pipelines[name]; exists {
		return fmt.Errorf("pipeline %q already registered", name)
	}
	e.pipelines[name] = p
	return nil
}

// Unregister removes a pipeline from the engine.
func (e *Engine) Unregister(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, exists := e.pipelines[name]; !exists {
		return fmt.Errorf("pipeline %q not found", name)
	}
	delete(e.pipelines, name)
	return nil
}

// Get returns a pipeline by name.
func (e *Engine) Get(name string) (*pipeline.Pipeline, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	p, ok := e.pipelines[name]
	if !ok {
		return nil, fmt.Errorf("pipeline %q not found", name)
	}
	return p, nil
}

// Run executes a named pipeline.
func (e *Engine) Run(name string) (*pipeline.RunStats, error) {
	p, err := e.Get(name)
	if err != nil {
		return nil, err
	}
	return p.Run()
}

// RunAll executes all registered pipelines sequentially.
func (e *Engine) RunAll() (map[string]*pipeline.RunStats, error) {
	e.mu.RLock()
	names := make([]string, 0, len(e.pipelines))
	for name := range e.pipelines {
		names = append(names, name)
	}
	e.mu.RUnlock()

	sort.Strings(names)

	results := make(map[string]*pipeline.RunStats)
	var firstErr error

	for _, name := range names {
		stats, err := e.Run(name)
		results[name] = stats
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("pipeline %q: %w", name, err)
		}
	}
	return results, firstErr
}

// Reset clears the state of a named pipeline.
func (e *Engine) Reset(name string) error {
	p, err := e.Get(name)
	if err != nil {
		return err
	}
	p.Reset()
	return nil
}

// ResetAll clears the state of all pipelines.
func (e *Engine) ResetAll() {
	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, p := range e.pipelines {
		p.Reset()
	}
}

// List returns information about all registered pipelines.
func (e *Engine) List() []PipelineInfo {
	e.mu.RLock()
	defer e.mu.RUnlock()

	infos := make([]PipelineInfo, 0, len(e.pipelines))
	for _, p := range e.pipelines {
		infos = append(infos, PipelineInfo{
			Name:        p.Name(),
			Status:      p.GetStatus().String(),
			Stages:      p.StageCount(),
			LastRun:     p.LastRun(),
			TrackedRows: p.Tracker().RowCount(),
		})
	}
	sort.Slice(infos, func(i, j int) bool {
		return infos[i].Name < infos[j].Name
	})
	return infos
}

// PipelineCount returns the number of registered pipelines.
func (e *Engine) PipelineCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.pipelines)
}

// Status returns status information about a specific pipeline.
func (e *Engine) Status(name string) (*PipelineInfo, error) {
	p, err := e.Get(name)
	if err != nil {
		return nil, err
	}
	info := &PipelineInfo{
		Name:        p.Name(),
		Status:      p.GetStatus().String(),
		Stages:      p.StageCount(),
		LastRun:     p.LastRun(),
		TrackedRows: p.Tracker().RowCount(),
	}
	return info, nil
}

// Save persists all pipeline state to the backing store.
func (e *Engine) Save() error {
	return e.store.Save()
}

// Load restores pipeline state from the backing store.
func (e *Engine) Load() error {
	return e.store.Load()
}

// Store returns the engine's backing store.
func (e *Engine) Store() *store.Store {
	return e.store
}
