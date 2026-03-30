// Package cdc implements hash-based change data capture (CDC).
// It provides content fingerprinting, version tracking, and delta detection
// to determine which data has changed and needs reprocessing.
package cdc

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Fingerprint represents a content hash used for change detection.
type Fingerprint [32]byte

// String returns the hex-encoded fingerprint.
func (f Fingerprint) String() string {
	return hex.EncodeToString(f[:])
}

// Short returns a shortened (first 8 chars) hex fingerprint for display.
func (f Fingerprint) Short() string {
	s := f.String()
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

// IsZero returns true if the fingerprint is all zeros (unset).
func (f Fingerprint) IsZero() bool {
	return f == Fingerprint{}
}

// ComputeFingerprint computes a SHA-256 fingerprint from arbitrary data.
// Data is serialized by converting each item to its string representation.
func ComputeFingerprint(data ...interface{}) Fingerprint {
	h := sha256.New()
	for _, d := range data {
		_, _ = fmt.Fprintf(h, "%v\x00", d)
	}
	var fp Fingerprint
	copy(fp[:], h.Sum(nil))
	return fp
}

// ComputeFingerprintBytes computes a fingerprint from raw byte slices.
func ComputeFingerprintBytes(chunks ...[]byte) Fingerprint {
	h := sha256.New()
	for _, chunk := range chunks {
		_, _ = h.Write(chunk)
		_, _ = h.Write([]byte{0})
	}
	var fp Fingerprint
	copy(fp[:], h.Sum(nil))
	return fp
}

// VersionKind indicates the relationship between the current processing logic
// and the logic that was used to produce a stored result.
type VersionKind int

const (
	// VersionUnknown means the logic version is not known.
	VersionUnknown VersionKind = iota
	// VersionCurrent means the same logic was used.
	VersionCurrent
	// VersionDifferent means the logic has changed since last processing.
	VersionDifferent
	// VersionNonExistent means the source no longer exists.
	VersionNonExistent
)

// String returns the string representation of a VersionKind.
func (v VersionKind) String() string {
	switch v {
	case VersionUnknown:
		return "unknown"
	case VersionCurrent:
		return "current"
	case VersionDifferent:
		return "different"
	case VersionNonExistent:
		return "non_existent"
	default:
		return "invalid"
	}
}

// SourceVersion tracks the version state of a source row.
type SourceVersion struct {
	// Ordinal is a monotonically increasing sequence number.
	Ordinal uint64
	// Kind indicates the logic compatibility.
	Kind VersionKind
	// ContentFingerprint is the hash of the current content.
	ContentFingerprint Fingerprint
	// LogicFingerprint is the hash of the transformation logic.
	LogicFingerprint Fingerprint
}

// ChangeKind represents the type of change detected.
type ChangeKind int

const (
	// ChangeNone means no change was detected.
	ChangeNone ChangeKind = iota
	// ChangeInsert means a new row was added.
	ChangeInsert
	// ChangeUpdate means an existing row was modified.
	ChangeUpdate
	// ChangeDelete means a row was removed.
	ChangeDelete
	// ChangeReprocess means the logic changed, requiring full reprocessing.
	ChangeReprocess
)

// String returns the string representation of a ChangeKind.
func (c ChangeKind) String() string {
	switch c {
	case ChangeNone:
		return "none"
	case ChangeInsert:
		return "insert"
	case ChangeUpdate:
		return "update"
	case ChangeDelete:
		return "delete"
	case ChangeReprocess:
		return "reprocess"
	default:
		return "unknown"
	}
}

// TrackedRow stores the state of a tracked row for change detection.
type TrackedRow struct {
	Key                string
	ContentFingerprint Fingerprint
	LogicFingerprint   Fingerprint
	Ordinal            uint64
	LastProcessed      time.Time
}

// ChangeEvent represents a detected change in the data.
type ChangeEvent struct {
	Key       string
	Kind      ChangeKind
	OldHash   Fingerprint
	NewHash   Fingerprint
	Ordinal   uint64
	Timestamp time.Time
}

// Tracker manages change detection for a set of rows using content fingerprinting.
type Tracker struct {
	mu   sync.RWMutex
	rows map[string]*TrackedRow
	// stats tracks aggregate change statistics.
	stats TrackerStats
}

// TrackerStats holds aggregate statistics about tracked changes.
type TrackerStats struct {
	Inserts    uint64
	Updates    uint64
	Deletes    uint64
	Skips      uint64
	Reprocesses uint64
	TotalRows  uint64
}

// NewTracker creates a new CDC tracker.
func NewTracker() *Tracker {
	return &Tracker{
		rows: make(map[string]*TrackedRow),
	}
}

// DetectChange compares the current content against stored state and returns a ChangeEvent.
// It uses the content fingerprint for change detection and the logic fingerprint
// to detect when transformation code has changed (requiring full reprocessing).
func (t *Tracker) DetectChange(key string, contentFP, logicFP Fingerprint, ordinal uint64) ChangeEvent {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	existing, found := t.rows[key]

	if !found {
		// New row: insert.
		t.rows[key] = &TrackedRow{
			Key:                key,
			ContentFingerprint: contentFP,
			LogicFingerprint:   logicFP,
			Ordinal:            ordinal,
			LastProcessed:      now,
		}
		t.stats.Inserts++
		t.stats.TotalRows++
		return ChangeEvent{
			Key:     key,
			Kind:    ChangeInsert,
			NewHash: contentFP,
			Ordinal: ordinal,
			Timestamp: now,
		}
	}

	// Check logic change first (transformation code changed).
	if existing.LogicFingerprint != logicFP {
		old := existing.ContentFingerprint
		existing.ContentFingerprint = contentFP
		existing.LogicFingerprint = logicFP
		existing.Ordinal = ordinal
		existing.LastProcessed = now
		t.stats.Reprocesses++
		return ChangeEvent{
			Key:       key,
			Kind:      ChangeReprocess,
			OldHash:   old,
			NewHash:   contentFP,
			Ordinal:   ordinal,
			Timestamp: now,
		}
	}

	// Content fingerprint comparison.
	if existing.ContentFingerprint == contentFP {
		// No change: skip.
		t.stats.Skips++
		return ChangeEvent{
			Key:       key,
			Kind:      ChangeNone,
			OldHash:   existing.ContentFingerprint,
			NewHash:   contentFP,
			Ordinal:   ordinal,
			Timestamp: now,
		}
	}

	// Content changed: update.
	old := existing.ContentFingerprint
	existing.ContentFingerprint = contentFP
	existing.Ordinal = ordinal
	existing.LastProcessed = now
	t.stats.Updates++
	return ChangeEvent{
		Key:       key,
		Kind:      ChangeUpdate,
		OldHash:   old,
		NewHash:   contentFP,
		Ordinal:   ordinal,
		Timestamp: now,
	}
}

// MarkDeleted marks a row as deleted and returns a delete event.
func (t *Tracker) MarkDeleted(key string) (ChangeEvent, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	existing, found := t.rows[key]
	if !found {
		return ChangeEvent{}, fmt.Errorf("key %q not found", key)
	}

	evt := ChangeEvent{
		Key:       key,
		Kind:      ChangeDelete,
		OldHash:   existing.ContentFingerprint,
		Ordinal:   existing.Ordinal,
		Timestamp: time.Now(),
	}
	delete(t.rows, key)
	t.stats.Deletes++
	t.stats.TotalRows--
	return evt, nil
}

// DetectDeletions compares the current set of keys against the tracked state
// and returns delete events for any keys that are no longer present.
func (t *Tracker) DetectDeletions(currentKeys []string) []ChangeEvent {
	t.mu.Lock()
	defer t.mu.Unlock()

	keySet := make(map[string]struct{}, len(currentKeys))
	for _, k := range currentKeys {
		keySet[k] = struct{}{}
	}

	var events []ChangeEvent
	for key, row := range t.rows {
		if _, exists := keySet[key]; !exists {
			events = append(events, ChangeEvent{
				Key:       key,
				Kind:      ChangeDelete,
				OldHash:   row.ContentFingerprint,
				Ordinal:   row.Ordinal,
				Timestamp: time.Now(),
			})
			delete(t.rows, key)
			t.stats.Deletes++
			t.stats.TotalRows--
		}
	}

	// Sort for deterministic output.
	sort.Slice(events, func(i, j int) bool {
		return events[i].Key < events[j].Key
	})
	return events
}

// GetRow returns the tracked state for a specific key.
func (t *Tracker) GetRow(key string) (*TrackedRow, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	row, ok := t.rows[key]
	if !ok {
		return nil, false
	}
	// Return a copy.
	cp := *row
	return &cp, true
}

// Keys returns all tracked keys, sorted.
func (t *Tracker) Keys() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	keys := make([]string, 0, len(t.rows))
	for k := range t.rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Stats returns a copy of the current tracker statistics.
func (t *Tracker) Stats() TrackerStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.stats
}

// Reset clears all tracked state and resets statistics.
func (t *Tracker) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rows = make(map[string]*TrackedRow)
	t.stats = TrackerStats{}
}

// RowCount returns the number of currently tracked rows.
func (t *Tracker) RowCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.rows)
}

// Snapshot returns a copy of all tracked rows for serialization.
func (t *Tracker) Snapshot() map[string]TrackedRow {
	t.mu.RLock()
	defer t.mu.RUnlock()
	snap := make(map[string]TrackedRow, len(t.rows))
	for k, v := range t.rows {
		snap[k] = *v
	}
	return snap
}

// Restore loads tracked rows from a snapshot (used for state recovery).
func (t *Tracker) Restore(snap map[string]TrackedRow) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if snap == nil {
		return errors.New("snapshot cannot be nil")
	}

	t.rows = make(map[string]*TrackedRow, len(snap))
	for k, v := range snap {
		cp := v
		t.rows[k] = &cp
	}
	t.stats.TotalRows = uint64(len(t.rows))
	return nil
}
