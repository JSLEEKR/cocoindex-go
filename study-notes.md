# CocoIndex Study Notes

## Project Overview

- **Repository**: [cocoindex-io/cocoindex](https://github.com/cocoindex-io/cocoindex)
- **Stars**: 6,652
- **Language**: Rust (core engine) + Python (API layer)
- **License**: Apache-2.0
- **Category**: Data Transformation / Incremental Processing

CocoIndex is an ultra-high-performance data transformation framework designed for AI applications. It features a Rust-based core engine with Python bindings, supporting incremental processing with built-in data lineage tracking.

## Architecture

### Layered Design

```
┌─────────────────────────────────────┐
│        Python API Layer             │
│  (flow.py, op.py, cli.py)          │
├─────────────────────────────────────┤
│        Rust Core Engine             │
│  ┌─────────┬──────────┬──────────┐  │
│  │ Builder  │ Executor │ Tracking │  │
│  │ (DAG)   │ (Eval)   │ (CDC)    │  │
│  └─────────┴──────────┴──────────┘  │
├─────────────────────────────────────┤
│        PostgreSQL (State Store)     │
└─────────────────────────────────────┘
```

### Source Structure

```
rust/cocoindex/src/
├── base/           # Core types: schema, value, spec, field_attrs
│   ├── schema.rs   # StructSchema, ValueType definitions
│   ├── value.rs    # Value enum, FieldValues, KeyValue
│   └── spec.rs     # Flow specification types
├── builder/        # DAG construction
│   ├── analyzer.rs # Flow analysis: builds DAG from user-defined flow
│   ├── plan.rs     # ExecutionPlan, AnalyzedOpScope, field references
│   └── flow_builder.rs # FlowBuilder: add_source, transform, collect
├── execution/      # Runtime engine
│   ├── evaluator.rs     # Executes transformations through DAG
│   ├── source_indexer.rs # Change detection at source level
│   ├── row_indexer.rs    # Row-level tracking + delta propagation
│   ├── db_tracking.rs    # PostgreSQL state persistence
│   ├── live_updater.rs   # Continuous monitoring
│   └── memoization.rs    # Transform result caching
├── ops/            # Built-in operations
├── llm/            # LLM integration
└── service/        # HTTP server
```

## Core Algorithm: Incremental DAG Pipeline

### 1. Flow Definition (Builder Pattern)

Users define a pipeline as a series of operations:
```
Source → Transform → ForEach → Collect → Export
```

The Python API uses a lazy-evaluated builder pattern:
- `FlowBuilder.add_source()` creates initial `DataSlice`
- `.transform()` chains operations, returning new immutable `DataSlice`
- `DataScope` enables field assignment within row iteration
- `DataCollector` aggregates results for export

### 2. DAG Construction (Analyzer)

The `analyzer.rs` module converts the user-defined flow into an `ExecutionPlan`:

1. **OpScope** nodes form a tree structure with parent pointers
2. **DataScopeBuilder** tracks field schemas and definition fingerprints
3. **Field path resolution** traverses nested scopes via `scope_up_level`
4. Dependencies are implicit through **index-based field references**

The analyzed plan contains:
- `import_ops`: Source data ingestion
- `op_scope`: Tree of reactive operations (transform, forEach, collect)
- `export_ops`: Target output specifications

### 3. Hash-Based Change Detection (CDC)

The core innovation enabling incremental processing:

**Content Fingerprinting**:
- Each row gets a fingerprint: `Fingerprinter::default().with(&field_values)?.into_fingerprint()`
- Fingerprints are stored in the tracking database alongside ordinals
- On re-processing, the system compares stored vs. current fingerprint

**Source Version Tracking**:
```rust
pub struct SourceVersion {
    pub ordinal: Ordinal,          // Monotonic sequence number
    pub kind: SourceVersionKind,   // UnknownLogic, DifferentLogic, CurrentLogic, NonExistence
}
```

**Ordinal-based skip logic**: If ordinal hasn't advanced, skip processing entirely.

**Logic fingerprinting**: When transformation code changes, `process_logic_fingerprint` differs from stored value, triggering full reprocessing.

### 4. Delta Propagation

The `RowIndexer::update_source_row()` method orchestrates propagation:

1. **Phase 1**: Check ordinal-based skipping via `should_skip()`
2. **Evaluate**: Run `evaluate_source_entry()` through the DAG
3. **Collapse optimization**: If content fingerprint matches, update only tracking metadata
4. **Phase 2 (precommit)**: Stage target key mutations
5. **Phase 3**: Apply mutations to target storage asynchronously
6. **Phase 4**: Commit finalized tracking records

Key optimization -- `try_collapse()`:
- Compares stored fingerprint against current content hash
- If identical, skips all downstream evaluation
- Updates only the ordinal in the tracking table
- Tracks statistics: insertions, updates, reprocesses, deletions, skips

### 5. Evaluation Engine

`evaluator.rs` processes the DAG:

- **ScopeValueBuilder**: Mutable scope containing field values, uses `OnceLock` for single-definition semantics
- **Input Assembly**: Resolves field references across nested scopes via `RefList` linked-list
- **Caching**: Fingerprint-based cache lookup before computation
- **Timeout**: Configurable per-operation timeouts with warnings

### 6. State Persistence (PostgreSQL)

Tracking tables store:
- Source state: key-value pairs with JSON values
- Source tracking: ordinals, fingerprints, logic fingerprints per row
- Staging target keys: intermediate state before commit
- Target keys: finalized key mappings with fingerprints

Upsert pattern using `ON CONFLICT` for atomic state updates.

## Dependencies

- **Runtime**: PostgreSQL (required for state tracking)
- **Rust crates**: tokio (async), serde (serialization), sqlx (PostgreSQL)
- **Python**: click (CLI), pydantic-style type system
- **Optional**: Various LLM providers, vector databases

## CLI Commands

| Command | Description |
|---------|-------------|
| `ls` | List all flows |
| `show` | Display flow details and schema |
| `setup` | Configure backend storage |
| `drop` | Remove backend configuration |
| `update` | Sync index with data sources (supports `--live`, `--full-reprocess`) |
| `evaluate` | Generate output files without updating index |
| `server` | Start HTTP server for flow access |

## Weaknesses

1. **PostgreSQL dependency**: Requires a running PostgreSQL instance even for simple pipelines. Heavy for local/embedded use cases.
2. **Complex setup**: Rust + Python dual-language build, PyO3 bindings, multiple moving parts.
3. **No embedded storage option**: Cannot run standalone without external database.
4. **Python-only API**: No native Go/Java/JS SDKs for the pipeline definition layer.
5. **Tight coupling to PostgreSQL schema**: Tracking tables use PostgreSQL-specific features (JSONB, ON CONFLICT).
6. **Cold start overhead**: Python interpreter + Rust FFI initialization adds startup latency.
7. **Limited transform library**: Built-in transforms are focused on AI/embedding use cases, not general-purpose ETL.
8. **No horizontal scaling**: Single-process execution model, no distributed coordination.
9. **Error recovery**: Ordinal-based tracking requires careful handling of partial failures; crash during Phase 2-3 can leave staging data.

## What We Can Improve (cocoindex-go)

1. **Zero deps**: No PostgreSQL requirement. Embedded state store (in-memory + file persistence).
2. **Single binary**: `go install` and run. No Python, no Rust toolchain.
3. **Simpler API**: Go struct-based pipeline definition with fluent builder pattern.
4. **Faster cold start**: Native binary, no interpreter overhead.
5. **Built-in CLI**: First-class `run`, `status`, `reset`, `version` commands.
6. **Pure Go concurrency**: goroutines for parallel stage execution instead of async/await.
