// Package store provides an in-memory data store with optional file persistence.
// It replaces the PostgreSQL dependency from the original cocoindex with a zero-dep
// embedded store suitable for local and CI/CD usage.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Record represents a single stored data item.
type Record struct {
	Key       string                 `json:"key"`
	Value     map[string]interface{} `json:"value"`
	Hash      string                 `json:"hash"`
	UpdatedAt time.Time              `json:"updated_at"`
	Version   uint64                 `json:"version"`
}

// Collection is a named group of records.
type Collection struct {
	Name      string    `json:"name"`
	Records   []*Record `json:"records"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Store is a thread-safe in-memory data store with optional file persistence.
type Store struct {
	mu          sync.RWMutex
	collections map[string]*collection
	persistPath string
}

type collection struct {
	name    string
	records map[string]*Record
	created time.Time
	updated time.Time
}

// Options configures the store.
type Options struct {
	// PersistPath is the file path for state persistence. Empty means in-memory only.
	PersistPath string
}

// New creates a new Store with the given options.
func New(opts Options) *Store {
	return &Store{
		collections: make(map[string]*collection),
		persistPath: opts.PersistPath,
	}
}

// CreateCollection creates a new named collection. Returns an error if it already exists.
func (s *Store) CreateCollection(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if name == "" {
		return errors.New("collection name cannot be empty")
	}
	if _, exists := s.collections[name]; exists {
		return fmt.Errorf("collection %q already exists", name)
	}
	now := time.Now()
	s.collections[name] = &collection{
		name:    name,
		records: make(map[string]*Record),
		created: now,
		updated: now,
	}
	return nil
}

// EnsureCollection creates a collection if it does not already exist.
func (s *Store) EnsureCollection(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.collections[name]; !exists {
		now := time.Now()
		s.collections[name] = &collection{
			name:    name,
			records: make(map[string]*Record),
			created: now,
			updated: now,
		}
	}
}

// DropCollection removes a collection and all its records.
func (s *Store) DropCollection(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.collections[name]; !exists {
		return fmt.Errorf("collection %q not found", name)
	}
	delete(s.collections, name)
	return nil
}

// Upsert inserts or updates a record in the given collection.
func (s *Store) Upsert(collectionName, key string, value map[string]interface{}, hash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return fmt.Errorf("collection %q not found", collectionName)
	}

	now := time.Now()
	if existing, ok := col.records[key]; ok {
		existing.Value = value
		existing.Hash = hash
		existing.UpdatedAt = now
		existing.Version++
	} else {
		col.records[key] = &Record{
			Key:       key,
			Value:     value,
			Hash:      hash,
			UpdatedAt: now,
			Version:   1,
		}
	}
	col.updated = now
	return nil
}

// Get retrieves a record by key from the given collection.
func (s *Store) Get(collectionName, key string) (*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return nil, fmt.Errorf("collection %q not found", collectionName)
	}

	rec, ok := col.records[key]
	if !ok {
		return nil, nil
	}
	// Return a copy.
	cp := *rec
	cpVal := make(map[string]interface{})
	for k, v := range rec.Value {
		cpVal[k] = v
	}
	cp.Value = cpVal
	return &cp, nil
}

// Delete removes a record from the given collection.
func (s *Store) Delete(collectionName, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return fmt.Errorf("collection %q not found", collectionName)
	}
	if _, ok := col.records[key]; !ok {
		return fmt.Errorf("key %q not found in collection %q", key, collectionName)
	}
	delete(col.records, key)
	col.updated = time.Now()
	return nil
}

// List returns all records in a collection, sorted by key.
func (s *Store) List(collectionName string) ([]*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return nil, fmt.Errorf("collection %q not found", collectionName)
	}

	result := make([]*Record, 0, len(col.records))
	for _, rec := range col.records {
		cp := *rec
		result = append(result, &cp)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Key < result[j].Key
	})
	return result, nil
}

// Count returns the number of records in a collection.
func (s *Store) Count(collectionName string) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return 0, fmt.Errorf("collection %q not found", collectionName)
	}
	return len(col.records), nil
}

// Collections returns the names of all collections, sorted.
func (s *Store) Collections() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	names := make([]string, 0, len(s.collections))
	for name := range s.collections {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// CollectionInfo returns metadata about a collection.
func (s *Store) CollectionInfo(name string) (*Collection, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	col, exists := s.collections[name]
	if !exists {
		return nil, fmt.Errorf("collection %q not found", name)
	}
	return &Collection{
		Name:      col.name,
		CreatedAt: col.created,
		UpdatedAt: col.updated,
	}, nil
}

// persistState is the JSON structure for file persistence.
type persistState struct {
	Collections map[string]*persistCollection `json:"collections"`
	SavedAt     time.Time                     `json:"saved_at"`
}

type persistCollection struct {
	Name    string             `json:"name"`
	Records map[string]*Record `json:"records"`
	Created time.Time          `json:"created"`
	Updated time.Time          `json:"updated"`
}

// Save persists the store state to disk. Requires PersistPath to be set.
func (s *Store) Save() error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.persistPath == "" {
		return errors.New("no persist path configured")
	}

	state := persistState{
		Collections: make(map[string]*persistCollection),
		SavedAt:     time.Now(),
	}
	for name, col := range s.collections {
		records := make(map[string]*Record, len(col.records))
		for k, v := range col.records {
			records[k] = v
		}
		state.Collections[name] = &persistCollection{
			Name:    col.name,
			Records: records,
			Created: col.created,
			Updated: col.updated,
		}
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	dir := filepath.Dir(s.persistPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create directory: %w", err)
	}

	tmpPath := s.persistPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}

	if err := os.Rename(tmpPath, s.persistPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename: %w", err)
	}
	return nil
}

// Load restores store state from disk. Requires PersistPath to be set.
func (s *Store) Load() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.persistPath == "" {
		return errors.New("no persist path configured")
	}

	data, err := os.ReadFile(s.persistPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No state to load.
		}
		return fmt.Errorf("read state file: %w", err)
	}

	var state persistState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("unmarshal state: %w", err)
	}

	s.collections = make(map[string]*collection, len(state.Collections))
	for name, pc := range state.Collections {
		s.collections[name] = &collection{
			name:    pc.Name,
			records: pc.Records,
			created: pc.Created,
			updated: pc.Updated,
		}
	}
	return nil
}

// Clear removes all collections and records from the store.
func (s *Store) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.collections = make(map[string]*collection)
}

// BatchUpsert inserts or updates multiple records atomically.
func (s *Store) BatchUpsert(collectionName string, records []*Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return fmt.Errorf("collection %q not found", collectionName)
	}

	now := time.Now()
	for _, rec := range records {
		if existing, ok := col.records[rec.Key]; ok {
			existing.Value = rec.Value
			existing.Hash = rec.Hash
			existing.UpdatedAt = now
			existing.Version++
		} else {
			newRec := *rec
			newRec.UpdatedAt = now
			if newRec.Version == 0 {
				newRec.Version = 1
			}
			col.records[rec.Key] = &newRec
		}
	}
	col.updated = now
	return nil
}

// BatchDelete removes multiple records atomically.
func (s *Store) BatchDelete(collectionName string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	col, exists := s.collections[collectionName]
	if !exists {
		return fmt.Errorf("collection %q not found", collectionName)
	}

	for _, key := range keys {
		delete(col.records, key)
	}
	col.updated = time.Now()
	return nil
}
