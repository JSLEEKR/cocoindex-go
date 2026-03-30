package cdc

import (
	"testing"
)

func TestComputeFingerprint(t *testing.T) {
	fp1 := ComputeFingerprint("hello", "world")
	fp2 := ComputeFingerprint("hello", "world")
	fp3 := ComputeFingerprint("hello", "world!")

	if fp1 != fp2 {
		t.Error("same input should produce same fingerprint")
	}
	if fp1 == fp3 {
		t.Error("different input should produce different fingerprint")
	}
}

func TestComputeFingerprintBytes(t *testing.T) {
	fp1 := ComputeFingerprintBytes([]byte("hello"), []byte("world"))
	fp2 := ComputeFingerprintBytes([]byte("hello"), []byte("world"))
	fp3 := ComputeFingerprintBytes([]byte("hello"), []byte("earth"))

	if fp1 != fp2 {
		t.Error("same input should produce same fingerprint")
	}
	if fp1 == fp3 {
		t.Error("different input should produce different fingerprint")
	}
}

func TestFingerprintString(t *testing.T) {
	fp := ComputeFingerprint("test")
	s := fp.String()
	if len(s) != 64 { // SHA-256 hex is 64 chars
		t.Errorf("expected 64 char hex string, got %d chars: %s", len(s), s)
	}
}

func TestFingerprintShort(t *testing.T) {
	fp := ComputeFingerprint("test")
	s := fp.Short()
	if len(s) != 8 {
		t.Errorf("expected 8 char short hex, got %d chars: %s", len(s), s)
	}
}

func TestFingerprintIsZero(t *testing.T) {
	var zeroFP Fingerprint
	if !zeroFP.IsZero() {
		t.Error("zero fingerprint should return true")
	}
	fp := ComputeFingerprint("non-zero")
	if fp.IsZero() {
		t.Error("non-zero fingerprint should return false")
	}
}

func TestVersionKindString(t *testing.T) {
	tests := []struct {
		kind VersionKind
		want string
	}{
		{VersionUnknown, "unknown"},
		{VersionCurrent, "current"},
		{VersionDifferent, "different"},
		{VersionNonExistent, "non_existent"},
		{VersionKind(99), "invalid"},
	}
	for _, tc := range tests {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("VersionKind(%d).String() = %q, want %q", tc.kind, got, tc.want)
		}
	}
}

func TestChangeKindString(t *testing.T) {
	tests := []struct {
		kind ChangeKind
		want string
	}{
		{ChangeNone, "none"},
		{ChangeInsert, "insert"},
		{ChangeUpdate, "update"},
		{ChangeDelete, "delete"},
		{ChangeReprocess, "reprocess"},
		{ChangeKind(99), "unknown"},
	}
	for _, tc := range tests {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("ChangeKind(%d).String() = %q, want %q", tc.kind, got, tc.want)
		}
	}
}

func TestTrackerDetectInsert(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data1")
	logicFP := ComputeFingerprint("logic1")

	evt := tr.DetectChange("key1", fp, logicFP, 1)
	if evt.Kind != ChangeInsert {
		t.Errorf("expected insert, got %s", evt.Kind)
	}
	if evt.Key != "key1" {
		t.Errorf("expected key 'key1', got %q", evt.Key)
	}
	if tr.RowCount() != 1 {
		t.Errorf("expected 1 tracked row, got %d", tr.RowCount())
	}
}

func TestTrackerDetectNoChange(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data1")
	logicFP := ComputeFingerprint("logic1")

	tr.DetectChange("key1", fp, logicFP, 1)
	evt := tr.DetectChange("key1", fp, logicFP, 2)
	if evt.Kind != ChangeNone {
		t.Errorf("expected no change, got %s", evt.Kind)
	}
}

func TestTrackerDetectUpdate(t *testing.T) {
	tr := NewTracker()
	fp1 := ComputeFingerprint("data1")
	fp2 := ComputeFingerprint("data2")
	logicFP := ComputeFingerprint("logic1")

	tr.DetectChange("key1", fp1, logicFP, 1)
	evt := tr.DetectChange("key1", fp2, logicFP, 2)
	if evt.Kind != ChangeUpdate {
		t.Errorf("expected update, got %s", evt.Kind)
	}
	if evt.OldHash != fp1 {
		t.Error("expected old hash to be fp1")
	}
	if evt.NewHash != fp2 {
		t.Error("expected new hash to be fp2")
	}
}

func TestTrackerDetectReprocess(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data1")
	logicFP1 := ComputeFingerprint("logic_v1")
	logicFP2 := ComputeFingerprint("logic_v2")

	tr.DetectChange("key1", fp, logicFP1, 1)
	evt := tr.DetectChange("key1", fp, logicFP2, 2)
	if evt.Kind != ChangeReprocess {
		t.Errorf("expected reprocess, got %s", evt.Kind)
	}
}

func TestTrackerMarkDeleted(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data1")
	logicFP := ComputeFingerprint("logic1")

	tr.DetectChange("key1", fp, logicFP, 1)
	evt, err := tr.MarkDeleted("key1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if evt.Kind != ChangeDelete {
		t.Errorf("expected delete, got %s", evt.Kind)
	}
	if tr.RowCount() != 0 {
		t.Errorf("expected 0 rows, got %d", tr.RowCount())
	}
}

func TestTrackerMarkDeletedNotFound(t *testing.T) {
	tr := NewTracker()
	_, err := tr.MarkDeleted("missing")
	if err == nil {
		t.Fatal("expected error for missing key")
	}
}

func TestTrackerDetectDeletions(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp, logicFP, 1)
	tr.DetectChange("b", fp, logicFP, 1)
	tr.DetectChange("c", fp, logicFP, 1)

	events := tr.DetectDeletions([]string{"a", "c"})
	if len(events) != 1 {
		t.Fatalf("expected 1 deletion, got %d", len(events))
	}
	if events[0].Key != "b" {
		t.Errorf("expected deleted key 'b', got %q", events[0].Key)
	}
	if tr.RowCount() != 2 {
		t.Errorf("expected 2 remaining rows, got %d", tr.RowCount())
	}
}

func TestTrackerDetectDeletionsAllGone(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp, logicFP, 1)
	tr.DetectChange("b", fp, logicFP, 1)

	events := tr.DetectDeletions([]string{})
	if len(events) != 2 {
		t.Fatalf("expected 2 deletions, got %d", len(events))
	}
}

func TestTrackerGetRow(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("key1", fp, logicFP, 42)
	row, ok := tr.GetRow("key1")
	if !ok {
		t.Fatal("expected to find row")
	}
	if row.Key != "key1" {
		t.Errorf("expected key 'key1', got %q", row.Key)
	}
	if row.Ordinal != 42 {
		t.Errorf("expected ordinal 42, got %d", row.Ordinal)
	}
	if row.ContentFingerprint != fp {
		t.Error("unexpected content fingerprint")
	}

	_, ok = tr.GetRow("missing")
	if ok {
		t.Error("expected not found for missing key")
	}
}

func TestTrackerKeys(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("c", fp, logicFP, 1)
	tr.DetectChange("a", fp, logicFP, 1)
	tr.DetectChange("b", fp, logicFP, 1)

	keys := tr.Keys()
	if len(keys) != 3 {
		t.Fatalf("expected 3 keys, got %d", len(keys))
	}
	if keys[0] != "a" || keys[1] != "b" || keys[2] != "c" {
		t.Errorf("keys not sorted: %v", keys)
	}
}

func TestTrackerStats(t *testing.T) {
	tr := NewTracker()
	fp1 := ComputeFingerprint("data1")
	fp2 := ComputeFingerprint("data2")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp1, logicFP, 1) // insert
	tr.DetectChange("a", fp1, logicFP, 2) // skip
	tr.DetectChange("a", fp2, logicFP, 3) // update

	stats := tr.Stats()
	if stats.Inserts != 1 {
		t.Errorf("expected 1 insert, got %d", stats.Inserts)
	}
	if stats.Skips != 1 {
		t.Errorf("expected 1 skip, got %d", stats.Skips)
	}
	if stats.Updates != 1 {
		t.Errorf("expected 1 update, got %d", stats.Updates)
	}
}

func TestTrackerReset(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp, logicFP, 1)
	tr.Reset()

	if tr.RowCount() != 0 {
		t.Errorf("expected 0 rows after reset, got %d", tr.RowCount())
	}
	stats := tr.Stats()
	if stats.Inserts != 0 {
		t.Error("expected 0 inserts after reset")
	}
}

func TestTrackerSnapshot(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp, logicFP, 1)
	tr.DetectChange("b", fp, logicFP, 2)

	snap := tr.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 items in snapshot, got %d", len(snap))
	}
	if snap["a"].ContentFingerprint != fp {
		t.Error("unexpected fingerprint in snapshot")
	}
}

func TestTrackerRestore(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("a", fp, logicFP, 1)
	snap := tr.Snapshot()

	tr.Reset()
	err := tr.Restore(snap)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tr.RowCount() != 1 {
		t.Errorf("expected 1 row after restore, got %d", tr.RowCount())
	}
	row, ok := tr.GetRow("a")
	if !ok {
		t.Fatal("expected to find restored row")
	}
	if row.ContentFingerprint != fp {
		t.Error("restored row has wrong fingerprint")
	}
}

func TestTrackerRestoreNil(t *testing.T) {
	tr := NewTracker()
	err := tr.Restore(nil)
	if err == nil {
		t.Fatal("expected error for nil snapshot")
	}
}

func TestTrackerMultipleKeys(t *testing.T) {
	tr := NewTracker()
	logicFP := ComputeFingerprint("logic")

	for i := 0; i < 50; i++ {
		fp := ComputeFingerprint(i)
		tr.DetectChange(string(rune('a'+i)), fp, logicFP, uint64(i))
	}
	if tr.RowCount() != 50 {
		t.Errorf("expected 50 rows, got %d", tr.RowCount())
	}
	stats := tr.Stats()
	if stats.Inserts != 50 {
		t.Errorf("expected 50 inserts, got %d", stats.Inserts)
	}
}

func TestTrackerOrdinalUpdate(t *testing.T) {
	tr := NewTracker()
	fp := ComputeFingerprint("data")
	logicFP := ComputeFingerprint("logic")

	tr.DetectChange("key1", fp, logicFP, 10)
	row, _ := tr.GetRow("key1")
	if row.Ordinal != 10 {
		t.Errorf("expected ordinal 10, got %d", row.Ordinal)
	}

	// Update with same content but higher ordinal.
	tr.DetectChange("key1", fp, logicFP, 20)
	// Ordinal should not change since content was same (skip).
	row, _ = tr.GetRow("key1")
	if row.Ordinal != 10 {
		t.Errorf("expected ordinal to stay 10, got %d", row.Ordinal)
	}

	// Update with different content.
	fp2 := ComputeFingerprint("new data")
	tr.DetectChange("key1", fp2, logicFP, 30)
	row, _ = tr.GetRow("key1")
	if row.Ordinal != 30 {
		t.Errorf("expected ordinal 30, got %d", row.Ordinal)
	}
}

func TestFingerprintDifferentInputs(t *testing.T) {
	// Ensure different strings produce different fingerprints.
	fp1 := ComputeFingerprint("hello")
	fp2 := ComputeFingerprint("world")
	if fp1 == fp2 {
		t.Error("different strings should produce different fingerprints")
	}
}

func TestFingerprintEmpty(t *testing.T) {
	fp1 := ComputeFingerprint()
	fp2 := ComputeFingerprint()
	if fp1 != fp2 {
		t.Error("empty fingerprints should be equal")
	}
	if fp1.IsZero() {
		t.Error("hash of no data should not be zero (it hashes nothing but still runs SHA-256)")
	}
}
