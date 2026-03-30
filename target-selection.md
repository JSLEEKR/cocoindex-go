# V2 Target Selection: cocoindex-go

## Selected Project

| Field | Value |
|-------|-------|
| **Original** | [cocoindex-io/cocoindex](https://github.com/cocoindex-io/cocoindex) |
| **Stars** | 6,652 |
| **Language** | Rust (core engine) + Python (API layer) |
| **License** | Apache-2.0 |
| **Our Name** | cocoindex-go |
| **Our Language** | Go |
| **Category** | Data Transformation / Incremental Processing |

## Why This Project

### Trending Signal
- **momentum_score**: 7.9/10
- **trend_score**: 2.4 (steady growth, established project)
- **stars_per_day_avg**: 17.1 over 389 days
- **recent_commits_30d**: 18 (active maintenance)
- Category: Knowledge Management / Data Engineering

### Learning Value
1. **Incremental Processing** -- The core innovation: define a data transformation pipeline once, and the engine only reprocesses what changed. This is a fundamental pattern (CDC / Change Data Capture) that applies to many real-world systems.
2. **Data Lineage** -- Track which outputs came from which inputs, enabling targeted reprocessing and debugging.
3. **Declarative Pipeline DSL** -- Users define transformations as a flow (source -> transform -> sink), and the engine handles execution order, parallelism, and incremental updates.
4. **Rust-to-Go Architecture Translation** -- The original uses Rust for the core engine with Python bindings. Reimplementing in pure Go teaches how to achieve similar performance with Go's concurrency model.

### Core Logic (Reimplementable in 1 Day)
The essential algorithm:
1. **Flow Definition** -- Parse a declarative pipeline (source -> transform steps -> target)
2. **Dependency Graph** -- Build a DAG of transformation steps with input/output tracking
3. **Incremental Execution** -- On data change, propagate only through affected nodes
4. **Data Fingerprinting** -- Hash-based change detection to skip unchanged data
5. **Built-in Transforms** -- Chunking, embedding, key extraction, collection

### What We Can Improve
- **Zero external dependencies** -- Original requires PostgreSQL for state; ours uses embedded storage (BoltDB or SQLite)
- **Single binary** -- No Python/Rust dual setup; just `go install`
- **Simpler API** -- Go struct-based pipeline definition instead of Python decorators
- **Built-in CLI** -- Run, inspect, and debug pipelines from the command line
- **Faster cold start** -- No Python interpreter overhead

## Exclusion Rationale (Other Candidates)

| Candidate | Stars | Why Not |
|-----------|-------|---------|
| edgequake (GraphRAG) | 1.5K | Too similar to lightrag-go (already done) |
| ouroboros (Spec-first workflow) | 1.9K | Core is prompt engineering, not algorithmic |
| opik (LLM observability) | 18.5K | Too large, UI-heavy (React dashboard) |
| Scrapling (Web scraping) | 33.5K | Too large, browser-dependent |
| spiceai (SQL engine) | 2.8K | Too broad scope for 1-day reimplement |
| Helicone (LLM proxy) | 5.4K | UI-heavy, cloud-dependent |
| robotgo (GUI automation) | 10.6K | CGo-heavy, platform-specific |
| context7 (Doc for LLMs) | 50.8K | Over 50K stars limit |

## Similarity Check

| Existing Project | Overlap | Verdict |
|-----------------|---------|---------|
| dagrun (dagu) | Both use DAGs | dagrun = task scheduling; cocoindex = data transformation with incremental semantics. Different domains. |
| lightrag-go (LightRAG) | Both process documents | LightRAG = GraphRAG retrieval; cocoindex = general data pipeline framework. No overlap. |
| rtk-go (rtk) | None | Token optimization vs data transformation. |

## Implementation Plan (High-Level)

### Phase 1: Core Engine
- Flow definition (source, transform, target nodes)
- DAG builder with topological sort
- Basic execution engine (full reprocess)

### Phase 2: Incremental Processing
- Content fingerprinting (hash-based change detection)
- State store (BoltDB) for tracking processed items
- Delta propagation through the DAG

### Phase 3: Built-in Operations
- Text chunking (fixed-size, sentence-based)
- Key extraction (field selection, computed keys)
- Collection output (group results by key)
- Custom function transforms

### Phase 4: CLI and API
- `cocoindex-go run` -- Execute a pipeline
- `cocoindex-go status` -- Show pipeline state
- `cocoindex-go reset` -- Clear incremental state
- Programmatic Go API for embedding

## Success Criteria
- 80+ tests
- Benchmark against original (setup time, processing speed)
- Comparison report with specific metrics
- Single binary, zero external deps
