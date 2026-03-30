# cocoindex-go

[![Go](https://img.shields.io/badge/Go-1.21+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://go.dev)
[![Tests](https://img.shields.io/badge/Tests-169-success?style=for-the-badge)](https://github.com/JSLEEKR/cocoindex-go)
[![Zero Deps](https://img.shields.io/badge/Dependencies-Zero-brightgreen?style=for-the-badge)](https://github.com/JSLEEKR/cocoindex-go/blob/master/go.mod)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue?style=for-the-badge)](LICENSE)

Re-implementation of [cocoindex](https://github.com/cocoindex-io/cocoindex) in Go -- an incremental data transformation pipeline with hash-based change detection (CDC), zero external dependencies.

## Why This Exists

The original cocoindex is an excellent data transformation framework, but it requires PostgreSQL for state tracking and has a complex Rust + Python dual-language setup. **cocoindex-go** provides the same core concepts in a single binary with zero dependencies:

| Feature | Original (cocoindex) | cocoindex-go |
|---------|---------------------|--------------|
| Language | Rust core + Python bindings | Pure Go |
| State Store | PostgreSQL (required) | In-memory + file persistence |
| Installation | `pip install cocoindex` + PostgreSQL setup | `go install` (single binary) |
| Cold Start | Python interpreter + Rust FFI | ~1ms native binary |
| Dependencies | tokio, serde, sqlx, PyO3, click... | Zero external deps |
| Change Detection | Fingerprint + ordinal tracking | SHA-256 fingerprint + ordinal tracking |

## Core Concepts

### DAG-Based Pipeline

Data flows through a directed acyclic graph of operations:

```
Source -> Transform -> Collect -> Export
           |
           v
    Hash-based CDC
  (skip unchanged data)
```

### Hash-Based Change Detection (CDC)

Every record gets a SHA-256 content fingerprint. On subsequent runs, the engine compares fingerprints to skip unchanged data:

```go
// First run: 1000 records processed (1000 inserts)
// Second run: same data -> 0 records processed (1000 skips)
// Third run: 5 records changed -> 5 processed (5 updates, 995 skips)
```

### Delta Propagation

When transformation logic changes (detected via logic fingerprints), only affected records are reprocessed. This mirrors the original cocoindex's `SourceVersion` tracking with `ordinal` + `VersionKind`.

## Installation

```bash
go install github.com/JSLEEKR/cocoindex-go/cmd/cocoindex-go@latest
```

Or build from source:

```bash
git clone https://github.com/JSLEEKR/cocoindex-go.git
cd cocoindex-go
go build ./cmd/cocoindex-go
```

## CLI Usage

```bash
# Run the demo pipeline
cocoindex-go demo

# Run a pipeline
cocoindex-go run

# Run with state persistence
cocoindex-go run --state ./pipeline.json

# Check pipeline status
cocoindex-go status

# Reset pipeline state
cocoindex-go reset

# JSON output
cocoindex-go run --json

# Show version
cocoindex-go version
```

### Demo Output

```
=== CocoIndex-Go Demo ===

Building pipeline: source -> split -> collect -> export

--- First Run (all new data) ---
  [doc1] Go provides goroutines for concurrent execution
  [doc1] Channels enable safe communication between goroutines
  [doc1] Select statements multiplex channel operations.
  [doc2] Interfaces in Go are satisfied implicitly
  ...
  Inserts: 3, Skips: 0

--- Second Run (no changes, should skip) ---
  Inserts: 0, Skips: 3

Demo complete. CDC detected no changes on second run.
```

## Go API

### Building a Pipeline

```go
package main

import (
    "fmt"
    "github.com/JSLEEKR/cocoindex-go/pkg/pipeline"
    "github.com/JSLEEKR/cocoindex-go/pkg/transform"
)

func main() {
    p, err := pipeline.NewBuilder("my-pipeline").
        Source("docs", func() ([]transform.Record, error) {
            return []transform.Record{
                {"id": "1", "content": "Hello world. Goodbye world."},
                {"id": "2", "content": "Go is fast. Go is simple."},
            }, nil
        }).
        Transform(transform.NewSplit("content", ". ")).
        Collect("id").
        Export("stdout", func(records []transform.Record) error {
            for _, rec := range records {
                fmt.Printf("[%v] %v\n", rec["id"], rec["chunk"])
            }
            return nil
        }).
        Build()
    if err != nil {
        panic(err)
    }

    // First run: processes everything.
    stats, _ := p.Run()
    fmt.Printf("Inserts: %d, Skips: %d\n", stats.Inserts, stats.Skips)

    // Second run: skips unchanged data.
    stats, _ = p.Run()
    fmt.Printf("Inserts: %d, Skips: %d\n", stats.Inserts, stats.Skips)
}
```

### Built-in Transforms

```go
// Split text by delimiter
transform.NewSplit("content", ". ")

// Filter records by predicate
transform.NewFilter(func(r transform.Record) (bool, error) {
    score, _ := r["score"].(int)
    return score > 5, nil
})

// Map: transform each record
transform.NewMap(func(r transform.Record) (transform.Record, error) {
    name, _ := r["name"].(string)
    r["name"] = strings.ToUpper(name)
    return r, nil
})

// Chunk text into fixed-size pieces (measured in runes, not bytes)
transform.NewChunk("content", transform.ChunkOptions{
    Size:    100,
    Overlap: 20,
})

// Chunk text at sentence boundaries
transform.NewSentenceChunk("content", 200)

// Extract specific fields
transform.NewExtractKeys("id", "name", "score")

// Rename a field
transform.NewRename("old_name", "new_name")

// Flatten nested maps
transform.NewFlatten("metadata", "meta_")

// Chain multiple transforms
transform.Chain(
    transform.NewSplit("content", ". "),
    transform.NewFilter(func(r transform.Record) (bool, error) {
        chunk, _ := r["chunk"].(string)
        return len(chunk) > 10, nil
    }),
)
```

### Using the Engine

```go
import "github.com/JSLEEKR/cocoindex-go/pkg/engine"

eng := engine.New(store.New(store.Options{
    PersistPath: "./state.json",
}))

// Register multiple pipelines.
eng.Register(pipeline1)
eng.Register(pipeline2)

// Run all pipelines.
results, _ := eng.RunAll()

// Check status.
infos := eng.List()
for _, info := range infos {
    fmt.Printf("%s: %s (%d stages, %d tracked rows)\n",
        info.Name, info.Status, info.Stages, info.TrackedRows)
}

// Persist state.
eng.Save()
```

### CDC Tracker (Direct Use)

```go
import "github.com/JSLEEKR/cocoindex-go/pkg/cdc"

tracker := cdc.NewTracker()

// Compute content fingerprint.
fp := cdc.ComputeFingerprint("row content here")
logicFP := cdc.ComputeFingerprint("transform_v1")

// Detect changes.
event := tracker.DetectChange("row-key", fp, logicFP, ordinal)
switch event.Kind {
case cdc.ChangeInsert:
    // New row: process it.
case cdc.ChangeUpdate:
    // Content changed: reprocess.
case cdc.ChangeNone:
    // Unchanged: skip.
case cdc.ChangeReprocess:
    // Logic changed: must reprocess.
case cdc.ChangeDelete:
    // Row removed.
}

// Detect deletions (keys no longer present).
deletions := tracker.DetectDeletions(currentKeys)

// Snapshot/restore for persistence.
snap := tracker.Snapshot()
tracker.Restore(snap)
```

### DAG (Direct Use)

```go
import "github.com/JSLEEKR/cocoindex-go/pkg/dag"

g := dag.New()
g.AddNode(&dag.Node{ID: "source", Kind: dag.NodeSource})
g.AddNode(&dag.Node{ID: "transform", Kind: dag.NodeTransform})
g.AddNode(&dag.Node{ID: "export", Kind: dag.NodeExport})
g.AddEdge("source", "transform")
g.AddEdge("transform", "export")

// Cycle detection is automatic.
err := g.AddEdge("export", "source") // Returns error: would create cycle

// Topological sort for execution order.
sorted, _ := g.TopologicalSort()
```

## Architecture

```
┌──────────────────────────────────────────────┐
│                   CLI Layer                   │
│           cmd/cocoindex-go/main.go           │
├──────────────────────────────────────────────┤
│                Engine Layer                   │
│        pkg/engine/ — Pipeline Registry        │
├──────────────────────────────────────────────┤
│               Pipeline Layer                  │
│    pkg/pipeline/ — Builder + Execution        │
├────────┬──────────┬──────────┬───────────────┤
│  DAG   │   CDC    │  Store   │  Transform    │
│pkg/dag │ pkg/cdc  │pkg/store │pkg/transform  │
│        │          │          │               │
│Topo    │SHA-256   │In-memory │Split, Filter, │
│sort,   │finger-   │+ JSON    │Map, Chunk,    │
│cycle   │printing, │persist   │Extract, Chain │
│detect  │delta     │          │               │
│        │tracking  │          │               │
└────────┴──────────┴──────────┴───────────────┘
```

### Package Responsibilities

| Package | Description |
|---------|-------------|
| `pkg/dag` | Directed acyclic graph with topological sort and cycle detection |
| `pkg/cdc` | Hash-based change detection: fingerprinting, version tracking, delta detection |
| `pkg/store` | In-memory data store with JSON file persistence |
| `pkg/transform` | Built-in transformations: split, filter, map, chunk, extract, rename, flatten, chain |
| `pkg/pipeline` | Fluent builder API for pipeline construction and execution |
| `pkg/engine` | Pipeline registry, orchestration, and state management |
| `cmd/cocoindex-go` | CLI entry point |

## How CDC Works

The change detection system mirrors the original cocoindex's approach:

1. **Content Fingerprinting**: Each record gets a SHA-256 hash of its content
2. **Logic Fingerprinting**: Each transform gets a hash of its configuration/name
3. **Ordinal Tracking**: Monotonic sequence numbers track processing order
4. **Delta Detection**: Compare stored vs. current fingerprints to classify changes

```
Record arrives
     │
     ▼
┌─────────────┐     ┌──────────────┐
│ Compute      │     │ Stored       │
│ Content FP   │────>│ Fingerprint  │
│ (SHA-256)    │     │ Lookup       │
└─────────────┘     └──────┬───────┘
                           │
            ┌──────────────┼──────────────┐
            │              │              │
         Not Found      Same FP      Different FP
            │              │              │
         INSERT          SKIP          UPDATE
       (process)       (skip)        (reprocess)
```

When transform logic changes (detected via logic fingerprint mismatch), all affected records are marked for reprocessing regardless of content fingerprint.

## Testing

```bash
# Run all tests
go test ./...

# Run with verbose output
go test ./... -v

# Run specific package tests
go test ./pkg/cdc/...
go test ./pkg/dag/...

# Run with race detector
go test -race ./...
```

## Comparison with Original

See [comparison-report.md](comparison-report.md) for detailed benchmarks and feature comparison.

### Key Differences

| Aspect | Original cocoindex | cocoindex-go |
|--------|-------------------|--------------|
| **State Backend** | PostgreSQL (required) | In-memory + file (embedded) |
| **Pipeline Definition** | Python decorators + Rust FFI | Go fluent builder API |
| **Execution Model** | Async (tokio) | Goroutine-based concurrency |
| **Change Detection** | Content FP + ordinal + staging tables | Content FP + ordinal (simplified) |
| **Transform Library** | AI-focused (embedding, LLM) | General-purpose (split, chunk, filter, map) |
| **Persistence** | PostgreSQL JSONB + ON CONFLICT | JSON file with atomic write |
| **Build System** | Cargo + PyO3 + pip | `go build` (single step) |

## License

Apache-2.0 -- same as the original cocoindex.
