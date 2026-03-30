// Package transform provides built-in data transformation operations for the pipeline.
// Transforms are pure functions that take input data and produce output data.
// They include: split, filter, map, chunk, embed (placeholder), and key extraction.
package transform

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Record represents a data record flowing through the pipeline.
type Record map[string]interface{}

// Func is a function that transforms a single record.
type Func func(Record) ([]Record, error)

// FilterFunc is a predicate that determines whether a record passes the filter.
type FilterFunc func(Record) (bool, error)

// MapFunc transforms a single record into a single record.
type MapFunc func(Record) (Record, error)

// Transform is a named, reusable transformation operation.
type Transform struct {
	Name string
	Fn   Func
}

// Apply executes the transform on a set of records.
func (t *Transform) Apply(records []Record) ([]Record, error) {
	if t.Fn == nil {
		return nil, fmt.Errorf("transform %q has no function", t.Name)
	}
	var result []Record
	for _, rec := range records {
		out, err := t.Fn(rec)
		if err != nil {
			return nil, fmt.Errorf("transform %q: %w", t.Name, err)
		}
		result = append(result, out...)
	}
	return result, nil
}

// NewSplit creates a transform that splits a text field into multiple records.
// Each resulting record contains the original fields plus a "chunk" field with one piece.
func NewSplit(field, delimiter string) *Transform {
	return &Transform{
		Name: "split",
		Fn: func(rec Record) ([]Record, error) {
			val, ok := rec[field]
			if !ok {
				return nil, fmt.Errorf("field %q not found", field)
			}
			text, ok := val.(string)
			if !ok {
				return nil, fmt.Errorf("field %q is not a string", field)
			}
			parts := strings.Split(text, delimiter)
			var result []Record
			for i, part := range parts {
				if part == "" {
					continue
				}
				out := copyRecord(rec)
				out["chunk"] = part
				out["chunk_index"] = i
				result = append(result, out)
			}
			if len(result) == 0 {
				// Return empty slice, not nil, when all parts are empty.
				return []Record{}, nil
			}
			return result, nil
		},
	}
}

// NewFilter creates a transform that keeps only records matching a predicate.
func NewFilter(fn FilterFunc) *Transform {
	return &Transform{
		Name: "filter",
		Fn: func(rec Record) ([]Record, error) {
			pass, err := fn(rec)
			if err != nil {
				return nil, err
			}
			if pass {
				return []Record{rec}, nil
			}
			return nil, nil
		},
	}
}

// NewMap creates a transform that maps each record to a new record.
func NewMap(fn MapFunc) *Transform {
	return &Transform{
		Name: "map",
		Fn: func(rec Record) ([]Record, error) {
			out, err := fn(rec)
			if err != nil {
				return nil, err
			}
			return []Record{out}, nil
		},
	}
}

// ChunkOptions configures text chunking behavior.
type ChunkOptions struct {
	// Size is the maximum chunk size in runes (not bytes).
	Size int
	// Overlap is the number of overlapping runes between consecutive chunks.
	Overlap int
}

// Validate checks that the chunk options are valid.
func (o ChunkOptions) Validate() error {
	if o.Size <= 0 {
		return errors.New("chunk size must be positive")
	}
	if o.Overlap < 0 {
		return errors.New("chunk overlap must be non-negative")
	}
	if o.Overlap >= o.Size {
		return errors.New("chunk overlap must be less than chunk size")
	}
	return nil
}

// NewChunk creates a transform that splits a text field into fixed-size chunks.
// Size and overlap are measured in runes, not bytes, for proper Unicode support.
func NewChunk(field string, opts ChunkOptions) (*Transform, error) {
	if err := opts.Validate(); err != nil {
		return nil, fmt.Errorf("chunk options: %w", err)
	}
	return &Transform{
		Name: "chunk",
		Fn: func(rec Record) ([]Record, error) {
			val, ok := rec[field]
			if !ok {
				return nil, fmt.Errorf("field %q not found", field)
			}
			text, ok := val.(string)
			if !ok {
				return nil, fmt.Errorf("field %q is not a string", field)
			}
			chunks := chunkRunes(text, opts.Size, opts.Overlap)
			var result []Record
			for i, chunk := range chunks {
				out := copyRecord(rec)
				out["chunk"] = chunk
				out["chunk_index"] = i
				result = append(result, out)
			}
			if len(result) == 0 {
				return []Record{}, nil
			}
			return result, nil
		},
	}, nil
}

// NewSentenceChunk creates a transform that splits text into sentence-based chunks.
// It tries to break at sentence boundaries (period, question mark, exclamation mark).
func NewSentenceChunk(field string, maxSize int) (*Transform, error) {
	if maxSize <= 0 {
		return nil, errors.New("max size must be positive")
	}
	return &Transform{
		Name: "sentence_chunk",
		Fn: func(rec Record) ([]Record, error) {
			val, ok := rec[field]
			if !ok {
				return nil, fmt.Errorf("field %q not found", field)
			}
			text, ok := val.(string)
			if !ok {
				return nil, fmt.Errorf("field %q is not a string", field)
			}
			chunks := sentenceChunk(text, maxSize)
			var result []Record
			for i, chunk := range chunks {
				out := copyRecord(rec)
				out["chunk"] = chunk
				out["chunk_index"] = i
				result = append(result, out)
			}
			if len(result) == 0 {
				return []Record{}, nil
			}
			return result, nil
		},
	}, nil
}

// NewExtractKeys creates a transform that extracts specific fields from a record,
// discarding all others.
func NewExtractKeys(fields ...string) *Transform {
	return &Transform{
		Name: "extract_keys",
		Fn: func(rec Record) ([]Record, error) {
			out := make(Record, len(fields))
			for _, f := range fields {
				if val, ok := rec[f]; ok {
					out[f] = val
				}
			}
			return []Record{out}, nil
		},
	}
}

// NewRename creates a transform that renames a field.
func NewRename(from, to string) *Transform {
	return &Transform{
		Name: "rename",
		Fn: func(rec Record) ([]Record, error) {
			out := copyRecord(rec)
			if val, ok := out[from]; ok {
				out[to] = val
				delete(out, from)
			}
			return []Record{out}, nil
		},
	}
}

// NewFlatten creates a transform that flattens a nested field into top-level fields.
// The nested value must be a map[string]interface{}.
func NewFlatten(field, prefix string) *Transform {
	return &Transform{
		Name: "flatten",
		Fn: func(rec Record) ([]Record, error) {
			val, ok := rec[field]
			if !ok {
				return []Record{rec}, nil
			}
			nested, ok := val.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("field %q is not a map", field)
			}
			out := copyRecord(rec)
			delete(out, field)
			for k, v := range nested {
				key := k
				if prefix != "" {
					key = prefix + k
				}
				out[key] = v
			}
			return []Record{out}, nil
		},
	}
}

// Chain composes multiple transforms into a single transform.
func Chain(transforms ...*Transform) *Transform {
	names := make([]string, len(transforms))
	for i, t := range transforms {
		names[i] = t.Name
	}
	return &Transform{
		Name: "chain(" + strings.Join(names, "->") + ")",
		Fn: func(rec Record) ([]Record, error) {
			current := []Record{rec}
			for _, t := range transforms {
				var next []Record
				for _, r := range current {
					out, err := t.Fn(r)
					if err != nil {
						return nil, err
					}
					next = append(next, out...)
				}
				current = next
			}
			return current, nil
		},
	}
}

// chunkRunes splits text into chunks of the given rune size with overlap.
func chunkRunes(text string, size, overlap int) []string {
	runes := []rune(text)
	if len(runes) == 0 {
		return nil
	}

	step := size - overlap
	if step <= 0 {
		step = 1
	}

	var chunks []string
	for i := 0; i < len(runes); i += step {
		end := i + size
		if end > len(runes) {
			end = len(runes)
		}
		chunks = append(chunks, string(runes[i:end]))
		if end == len(runes) {
			break
		}
	}
	return chunks
}

// sentenceChunk splits text at sentence boundaries, respecting a max size.
func sentenceChunk(text string, maxSize int) []string {
	if utf8.RuneCountInString(text) <= maxSize {
		if text != "" {
			return []string{text}
		}
		return nil
	}

	var chunks []string
	remaining := text

	for len(remaining) > 0 {
		runes := []rune(remaining)
		if len(runes) <= maxSize {
			chunks = append(chunks, strings.TrimSpace(remaining))
			break
		}

		// Look for sentence boundary within maxSize.
		cutAt := -1
		for i := minInt(maxSize, len(runes)) - 1; i >= 0; i-- {
			r := runes[i]
			if r == '.' || r == '!' || r == '?' {
				// Check if next char is space or end.
				if i+1 >= len(runes) || unicode.IsSpace(runes[i+1]) {
					cutAt = i + 1
					break
				}
			}
		}

		if cutAt <= 0 {
			// No sentence boundary: cut at maxSize.
			cutAt = maxSize
		}

		chunk := strings.TrimSpace(string(runes[:cutAt]))
		if chunk != "" {
			chunks = append(chunks, chunk)
		}
		remaining = strings.TrimSpace(string(runes[cutAt:]))
	}
	return chunks
}

func copyRecord(rec Record) Record {
	cp := make(Record, len(rec))
	for k, v := range rec {
		cp[k] = v
	}
	return cp
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
