package store

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNewStore(t *testing.T) {
	s := New(Options{})
	if s == nil {
		t.Fatal("expected non-nil store")
	}
	if len(s.Collections()) != 0 {
		t.Error("expected 0 collections")
	}
}

func TestCreateCollection(t *testing.T) {
	s := New(Options{})
	err := s.CreateCollection("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	colls := s.Collections()
	if len(colls) != 1 || colls[0] != "test" {
		t.Errorf("expected [test], got %v", colls)
	}
}

func TestCreateCollectionDuplicate(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	err := s.CreateCollection("test")
	if err == nil {
		t.Fatal("expected error for duplicate collection")
	}
}

func TestCreateCollectionEmpty(t *testing.T) {
	s := New(Options{})
	err := s.CreateCollection("")
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestEnsureCollection(t *testing.T) {
	s := New(Options{})
	s.EnsureCollection("test")
	s.EnsureCollection("test") // should not error
	if len(s.Collections()) != 1 {
		t.Errorf("expected 1 collection, got %d", len(s.Collections()))
	}
}

func TestDropCollection(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	err := s.DropCollection("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(s.Collections()) != 0 {
		t.Error("expected 0 collections after drop")
	}
}

func TestDropCollectionNotFound(t *testing.T) {
	s := New(Options{})
	err := s.DropCollection("missing")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestUpsertAndGet(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")

	val := map[string]interface{}{"name": "Alice", "score": 42}
	err := s.Upsert("test", "key1", val, "hash1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	rec, err := s.Get("test", "key1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rec == nil {
		t.Fatal("expected non-nil record")
	}
	if rec.Key != "key1" {
		t.Errorf("expected key 'key1', got %q", rec.Key)
	}
	if rec.Value["name"] != "Alice" {
		t.Errorf("expected name=Alice, got %v", rec.Value["name"])
	}
	if rec.Hash != "hash1" {
		t.Errorf("expected hash 'hash1', got %q", rec.Hash)
	}
	if rec.Version != 1 {
		t.Errorf("expected version 1, got %d", rec.Version)
	}
}

func TestUpsertUpdate(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")

	_ = s.Upsert("test", "key1", map[string]interface{}{"v": 1}, "h1")
	_ = s.Upsert("test", "key1", map[string]interface{}{"v": 2}, "h2")

	rec, _ := s.Get("test", "key1")
	if rec.Value["v"] != 2 {
		t.Errorf("expected v=2 after update, got %v", rec.Value["v"])
	}
	if rec.Hash != "h2" {
		t.Errorf("expected hash 'h2', got %q", rec.Hash)
	}
	if rec.Version != 2 {
		t.Errorf("expected version 2, got %d", rec.Version)
	}
}

func TestUpsertMissingCollection(t *testing.T) {
	s := New(Options{})
	err := s.Upsert("missing", "key", map[string]interface{}{}, "h")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestGetMissing(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	rec, err := s.Get("test", "missing")
	if err != nil {
		t.Fatal(err)
	}
	if rec != nil {
		t.Error("expected nil for missing key")
	}
}

func TestGetMissingCollection(t *testing.T) {
	s := New(Options{})
	_, err := s.Get("missing", "key")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestDelete(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "key1", map[string]interface{}{}, "h")

	err := s.Delete("test", "key1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rec, _ := s.Get("test", "key1")
	if rec != nil {
		t.Error("expected nil after delete")
	}
}

func TestDeleteNotFound(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	err := s.Delete("test", "missing")
	if err == nil {
		t.Fatal("expected error for missing key")
	}
}

func TestDeleteMissingCollection(t *testing.T) {
	s := New(Options{})
	err := s.Delete("missing", "key")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestList(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "c", map[string]interface{}{}, "h")
	_ = s.Upsert("test", "a", map[string]interface{}{}, "h")
	_ = s.Upsert("test", "b", map[string]interface{}{}, "h")

	records, err := s.List("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(records))
	}
	// Should be sorted by key.
	if records[0].Key != "a" || records[1].Key != "b" || records[2].Key != "c" {
		t.Errorf("records not sorted: %v", records)
	}
}

func TestListMissingCollection(t *testing.T) {
	s := New(Options{})
	_, err := s.List("missing")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestCount(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "a", map[string]interface{}{}, "h")
	_ = s.Upsert("test", "b", map[string]interface{}{}, "h")

	count, err := s.Count("test")
	if err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Errorf("expected count 2, got %d", count)
	}
}

func TestCountMissingCollection(t *testing.T) {
	s := New(Options{})
	_, err := s.Count("missing")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestCollections(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("z")
	_ = s.CreateCollection("a")
	_ = s.CreateCollection("m")

	colls := s.Collections()
	if len(colls) != 3 {
		t.Fatalf("expected 3 collections, got %d", len(colls))
	}
	if colls[0] != "a" || colls[1] != "m" || colls[2] != "z" {
		t.Errorf("collections not sorted: %v", colls)
	}
}

func TestCollectionInfo(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")

	info, err := s.CollectionInfo("test")
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "test" {
		t.Errorf("expected name 'test', got %q", info.Name)
	}
	if info.CreatedAt.IsZero() {
		t.Error("expected non-zero created_at")
	}
}

func TestCollectionInfoNotFound(t *testing.T) {
	s := New(Options{})
	_, err := s.CollectionInfo("missing")
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestSaveAndLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	s1 := New(Options{PersistPath: path})
	_ = s1.CreateCollection("test")
	_ = s1.Upsert("test", "key1", map[string]interface{}{"name": "Alice"}, "h1")
	_ = s1.Upsert("test", "key2", map[string]interface{}{"name": "Bob"}, "h2")

	err := s1.Save()
	if err != nil {
		t.Fatalf("save error: %v", err)
	}

	// Verify file exists.
	if _, err := os.Stat(path); os.IsNotExist(err) {
		t.Fatal("state file not created")
	}

	// Load into new store.
	s2 := New(Options{PersistPath: path})
	err = s2.Load()
	if err != nil {
		t.Fatalf("load error: %v", err)
	}

	rec, _ := s2.Get("test", "key1")
	if rec == nil {
		t.Fatal("expected record after load")
	}
	if rec.Value["name"] != "Alice" {
		t.Errorf("expected name=Alice, got %v", rec.Value["name"])
	}
}

func TestSaveNoPath(t *testing.T) {
	s := New(Options{})
	err := s.Save()
	if err == nil {
		t.Fatal("expected error with no persist path")
	}
}

func TestLoadNoPath(t *testing.T) {
	s := New(Options{})
	err := s.Load()
	if err == nil {
		t.Fatal("expected error with no persist path")
	}
}

func TestLoadNonExistent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nonexistent.json")
	s := New(Options{PersistPath: path})
	err := s.Load()
	if err != nil {
		t.Fatalf("loading non-existent file should succeed silently, got: %v", err)
	}
}

func TestClear(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("a")
	_ = s.CreateCollection("b")
	s.Clear()
	if len(s.Collections()) != 0 {
		t.Error("expected 0 collections after clear")
	}
}

func TestBatchUpsert(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")

	records := []*Record{
		{Key: "a", Value: map[string]interface{}{"v": 1}, Hash: "h1"},
		{Key: "b", Value: map[string]interface{}{"v": 2}, Hash: "h2"},
		{Key: "c", Value: map[string]interface{}{"v": 3}, Hash: "h3"},
	}
	err := s.BatchUpsert("test", records)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	count, _ := s.Count("test")
	if count != 3 {
		t.Errorf("expected 3 records, got %d", count)
	}
}

func TestBatchUpsertMissingCollection(t *testing.T) {
	s := New(Options{})
	err := s.BatchUpsert("missing", []*Record{})
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestBatchDelete(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "a", map[string]interface{}{}, "h")
	_ = s.Upsert("test", "b", map[string]interface{}{}, "h")
	_ = s.Upsert("test", "c", map[string]interface{}{}, "h")

	err := s.BatchDelete("test", []string{"a", "c"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	count, _ := s.Count("test")
	if count != 1 {
		t.Errorf("expected 1 record after batch delete, got %d", count)
	}
}

func TestBatchDeleteMissingCollection(t *testing.T) {
	s := New(Options{})
	err := s.BatchDelete("missing", []string{"a"})
	if err == nil {
		t.Fatal("expected error for missing collection")
	}
}

func TestBatchDeleteNonExistentKeys(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "a", map[string]interface{}{}, "h")

	// Deleting non-existent keys should not error.
	err := s.BatchDelete("test", []string{"missing1", "missing2"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	count, _ := s.Count("test")
	if count != 1 {
		t.Errorf("expected 1 record unchanged, got %d", count)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("test")
	_ = s.Upsert("test", "key1", map[string]interface{}{"name": "Alice"}, "h")

	rec, _ := s.Get("test", "key1")
	rec.Value["name"] = "Modified"

	rec2, _ := s.Get("test", "key1")
	if rec2.Value["name"] != "Alice" {
		t.Error("modifying returned record should not affect stored record")
	}
}

func TestMultipleCollections(t *testing.T) {
	s := New(Options{})
	_ = s.CreateCollection("users")
	_ = s.CreateCollection("products")

	_ = s.Upsert("users", "u1", map[string]interface{}{"name": "Alice"}, "h")
	_ = s.Upsert("products", "p1", map[string]interface{}{"name": "Widget"}, "h")

	userCount, _ := s.Count("users")
	prodCount, _ := s.Count("products")
	if userCount != 1 || prodCount != 1 {
		t.Errorf("expected 1 user and 1 product, got %d and %d", userCount, prodCount)
	}
}
