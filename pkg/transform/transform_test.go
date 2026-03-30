package transform

import (
	"strings"
	"testing"
)

func TestSplit(t *testing.T) {
	split := NewSplit("content", ". ")
	records := []Record{
		{"id": "1", "content": "Hello world. Goodbye world"},
	}
	result, err := split.Apply(records)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 records, got %d", len(result))
	}
	if result[0]["chunk"] != "Hello world" {
		t.Errorf("expected 'Hello world', got %v", result[0]["chunk"])
	}
	if result[1]["chunk"] != "Goodbye world" {
		t.Errorf("expected 'Goodbye world', got %v", result[1]["chunk"])
	}
}

func TestSplitMissingField(t *testing.T) {
	split := NewSplit("missing", ",")
	_, err := split.Apply([]Record{{"id": "1"}})
	if err == nil {
		t.Fatal("expected error for missing field")
	}
}

func TestSplitNonString(t *testing.T) {
	split := NewSplit("content", ",")
	_, err := split.Apply([]Record{{"content": 42}})
	if err == nil {
		t.Fatal("expected error for non-string field")
	}
}

func TestSplitEmpty(t *testing.T) {
	split := NewSplit("content", ",")
	result, err := split.Apply([]Record{{"content": ""}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 0 {
		t.Errorf("expected 0 records for empty content, got %d", len(result))
	}
}

func TestSplitPreservesFields(t *testing.T) {
	split := NewSplit("content", ", ")
	result, err := split.Apply([]Record{
		{"id": "1", "type": "doc", "content": "a, b"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, r := range result {
		if r["id"] != "1" || r["type"] != "doc" {
			t.Errorf("original fields not preserved: %v", r)
		}
	}
}

func TestSplitChunkIndex(t *testing.T) {
	split := NewSplit("content", ",")
	result, err := split.Apply([]Record{{"content": "a,b,c"}})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range result {
		if r["chunk_index"] != i {
			t.Errorf("expected chunk_index %d, got %v", i, r["chunk_index"])
		}
	}
}

func TestFilter(t *testing.T) {
	filter := NewFilter(func(r Record) (bool, error) {
		val, _ := r["score"].(int)
		return val > 5, nil
	})
	records := []Record{
		{"id": "1", "score": 3},
		{"id": "2", "score": 8},
		{"id": "3", "score": 1},
	}
	result, err := filter.Apply(records)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 {
		t.Fatalf("expected 1 record, got %d", len(result))
	}
	if result[0]["id"] != "2" {
		t.Errorf("expected id '2', got %v", result[0]["id"])
	}
}

func TestFilterAll(t *testing.T) {
	filter := NewFilter(func(r Record) (bool, error) {
		return false, nil
	})
	result, err := filter.Apply([]Record{{"id": "1"}, {"id": "2"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 0 {
		t.Errorf("expected 0 records, got %d", len(result))
	}
}

func TestMap(t *testing.T) {
	m := NewMap(func(r Record) (Record, error) {
		name, _ := r["name"].(string)
		return Record{"name": strings.ToUpper(name)}, nil
	})
	records := []Record{{"name": "hello"}}
	result, err := m.Apply(records)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result[0]["name"] != "HELLO" {
		t.Errorf("expected 'HELLO', got %v", result[0]["name"])
	}
}

func TestChunk(t *testing.T) {
	chunk, err := NewChunk("text", ChunkOptions{Size: 10, Overlap: 0})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	records := []Record{
		{"id": "1", "text": "Hello World, this is a test of chunking"},
	}
	result, err := chunk.Apply(records)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(result))
	}
	// Each chunk should be at most 10 runes.
	for _, r := range result {
		c := r["chunk"].(string)
		runes := []rune(c)
		if len(runes) > 10 {
			t.Errorf("chunk exceeds size: %q (%d runes)", c, len(runes))
		}
	}
}

func TestChunkWithOverlap(t *testing.T) {
	chunk, err := NewChunk("text", ChunkOptions{Size: 10, Overlap: 3})
	if err != nil {
		t.Fatal(err)
	}
	result, err := chunk.Apply([]Record{{"text": "abcdefghijklmnop"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) < 2 {
		t.Fatal("expected multiple chunks with overlap")
	}
	// Verify overlap: end of first chunk should overlap with start of second.
	c1 := []rune(result[0]["chunk"].(string))
	c2 := []rune(result[1]["chunk"].(string))
	overlapRegion1 := string(c1[len(c1)-3:])
	overlapRegion2 := string(c2[:3])
	if overlapRegion1 != overlapRegion2 {
		t.Errorf("overlap mismatch: %q vs %q", overlapRegion1, overlapRegion2)
	}
}

func TestChunkInvalidOptions(t *testing.T) {
	_, err := NewChunk("text", ChunkOptions{Size: 0})
	if err == nil {
		t.Fatal("expected error for zero size")
	}
	_, err = NewChunk("text", ChunkOptions{Size: 5, Overlap: -1})
	if err == nil {
		t.Fatal("expected error for negative overlap")
	}
	_, err = NewChunk("text", ChunkOptions{Size: 5, Overlap: 5})
	if err == nil {
		t.Fatal("expected error for overlap >= size")
	}
}

func TestChunkUnicode(t *testing.T) {
	chunk, err := NewChunk("text", ChunkOptions{Size: 3, Overlap: 0})
	if err != nil {
		t.Fatal(err)
	}
	// Korean characters: each is 3 bytes but 1 rune.
	result, err := chunk.Apply([]Record{{"text": "안녕하세요세계"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range result {
		c := r["chunk"].(string)
		runes := []rune(c)
		if len(runes) > 3 {
			t.Errorf("chunk exceeds 3 runes: %q (%d runes)", c, len(runes))
		}
	}
}

func TestChunkEmpty(t *testing.T) {
	chunk, err := NewChunk("text", ChunkOptions{Size: 5, Overlap: 0})
	if err != nil {
		t.Fatal(err)
	}
	result, err := chunk.Apply([]Record{{"text": ""}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 0 {
		t.Errorf("expected 0 chunks for empty text, got %d", len(result))
	}
}

func TestSentenceChunk(t *testing.T) {
	chunk, err := NewSentenceChunk("text", 30)
	if err != nil {
		t.Fatal(err)
	}
	result, err := chunk.Apply([]Record{
		{"text": "Hello world. This is a test. Another sentence here."},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) < 2 {
		t.Fatalf("expected multiple sentence chunks, got %d", len(result))
	}
}

func TestSentenceChunkInvalid(t *testing.T) {
	_, err := NewSentenceChunk("text", 0)
	if err == nil {
		t.Fatal("expected error for zero max size")
	}
}

func TestSentenceChunkShortText(t *testing.T) {
	chunk, err := NewSentenceChunk("text", 100)
	if err != nil {
		t.Fatal(err)
	}
	result, err := chunk.Apply([]Record{{"text": "Short text."}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 {
		t.Errorf("expected 1 chunk, got %d", len(result))
	}
}

func TestExtractKeys(t *testing.T) {
	extract := NewExtractKeys("id", "name")
	records := []Record{
		{"id": "1", "name": "test", "score": 42, "extra": "stuff"},
	}
	result, err := extract.Apply(records)
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 {
		t.Fatal("expected 1 record")
	}
	if result[0]["id"] != "1" || result[0]["name"] != "test" {
		t.Errorf("unexpected result: %v", result[0])
	}
	if _, ok := result[0]["score"]; ok {
		t.Error("score should have been removed")
	}
}

func TestRename(t *testing.T) {
	rename := NewRename("old_name", "new_name")
	result, err := rename.Apply([]Record{{"old_name": "value", "keep": "yes"}})
	if err != nil {
		t.Fatal(err)
	}
	if result[0]["new_name"] != "value" {
		t.Errorf("expected new_name=value, got %v", result[0]["new_name"])
	}
	if _, ok := result[0]["old_name"]; ok {
		t.Error("old_name should have been removed")
	}
	if result[0]["keep"] != "yes" {
		t.Error("other fields should be preserved")
	}
}

func TestFlatten(t *testing.T) {
	flatten := NewFlatten("meta", "meta_")
	result, err := flatten.Apply([]Record{
		{"id": "1", "meta": map[string]interface{}{"author": "bob", "date": "2024"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result[0]["meta_author"] != "bob" {
		t.Errorf("expected meta_author=bob, got %v", result[0]["meta_author"])
	}
	if result[0]["meta_date"] != "2024" {
		t.Errorf("expected meta_date=2024, got %v", result[0]["meta_date"])
	}
	if _, ok := result[0]["meta"]; ok {
		t.Error("nested field should have been removed")
	}
}

func TestFlattenNoPrefix(t *testing.T) {
	flatten := NewFlatten("meta", "")
	result, err := flatten.Apply([]Record{
		{"id": "1", "meta": map[string]interface{}{"author": "bob"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result[0]["author"] != "bob" {
		t.Errorf("expected author=bob, got %v", result[0]["author"])
	}
}

func TestFlattenNotMap(t *testing.T) {
	flatten := NewFlatten("meta", "")
	_, err := flatten.Apply([]Record{{"meta": "not a map"}})
	if err == nil {
		t.Fatal("expected error for non-map field")
	}
}

func TestFlattenMissingField(t *testing.T) {
	flatten := NewFlatten("missing", "")
	result, err := flatten.Apply([]Record{{"id": "1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 {
		t.Fatal("expected 1 record")
	}
}

func TestChain(t *testing.T) {
	chain := Chain(
		NewSplit("content", ". "),
		NewFilter(func(r Record) (bool, error) {
			chunk, _ := r["chunk"].(string)
			return len(chunk) > 5, nil
		}),
	)
	records := []Record{
		{"content": "Hello. Hi. Goodbye world"},
	}
	result, err := chain.Apply(records)
	if err != nil {
		t.Fatal(err)
	}
	// "Hello" (5 chars, not > 5), "Hi" (2 chars), "Goodbye world" (13 chars) -> only 1 passes
	if len(result) != 1 {
		t.Fatalf("expected 1 record, got %d: %v", len(result), result)
	}
	if result[0]["chunk"] != "Goodbye world" {
		t.Errorf("expected 'Goodbye world', got %v", result[0]["chunk"])
	}
}

func TestChainEmpty(t *testing.T) {
	chain := Chain()
	result, err := chain.Apply([]Record{{"id": "1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 {
		t.Error("empty chain should pass through")
	}
}

func TestTransformNilFunction(t *testing.T) {
	tr := &Transform{Name: "nil_fn"}
	_, err := tr.Apply([]Record{{"id": "1"}})
	if err == nil {
		t.Fatal("expected error for nil function")
	}
}

func TestApplyMultipleRecords(t *testing.T) {
	m := NewMap(func(r Record) (Record, error) {
		name, _ := r["name"].(string)
		return Record{"name": strings.ToUpper(name)}, nil
	})
	records := []Record{
		{"name": "alice"},
		{"name": "bob"},
		{"name": "charlie"},
	}
	result, err := m.Apply(records)
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 3 {
		t.Fatalf("expected 3 records, got %d", len(result))
	}
	if result[0]["name"] != "ALICE" || result[1]["name"] != "BOB" || result[2]["name"] != "CHARLIE" {
		t.Errorf("unexpected results: %v", result)
	}
}

func TestChunkOptionsValidate(t *testing.T) {
	tests := []struct {
		opts    ChunkOptions
		wantErr bool
	}{
		{ChunkOptions{Size: 10, Overlap: 0}, false},
		{ChunkOptions{Size: 10, Overlap: 5}, false},
		{ChunkOptions{Size: 0, Overlap: 0}, true},
		{ChunkOptions{Size: -1, Overlap: 0}, true},
		{ChunkOptions{Size: 5, Overlap: -1}, true},
		{ChunkOptions{Size: 5, Overlap: 5}, true},
		{ChunkOptions{Size: 5, Overlap: 10}, true},
	}
	for _, tc := range tests {
		err := tc.opts.Validate()
		if (err != nil) != tc.wantErr {
			t.Errorf("Validate(%+v) error = %v, wantErr %v", tc.opts, err, tc.wantErr)
		}
	}
}

func TestChunkRunes(t *testing.T) {
	result := chunkRunes("abcdefghij", 3, 0)
	expected := []string{"abc", "def", "ghi", "j"}
	if len(result) != len(expected) {
		t.Fatalf("expected %d chunks, got %d: %v", len(expected), len(result), result)
	}
	for i, r := range result {
		if r != expected[i] {
			t.Errorf("chunk[%d] = %q, want %q", i, r, expected[i])
		}
	}
}

func TestChunkRunesEmpty(t *testing.T) {
	result := chunkRunes("", 5, 0)
	if result != nil {
		t.Errorf("expected nil for empty text, got %v", result)
	}
}

func TestSentenceChunkEmpty(t *testing.T) {
	chunk, _ := NewSentenceChunk("text", 100)
	result, err := chunk.Apply([]Record{{"text": ""}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 0 {
		t.Errorf("expected 0 chunks for empty text, got %d", len(result))
	}
}

func TestCopyRecordIndependence(t *testing.T) {
	original := Record{"id": "1", "name": "test"}
	cp := copyRecord(original)
	cp["name"] = "modified"
	if original["name"] != "test" {
		t.Error("modifying copy should not affect original")
	}
}
