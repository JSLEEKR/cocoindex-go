// Command cocoindex-go provides a CLI for managing incremental data transformation pipelines.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/JSLEEKR/cocoindex-go/pkg/engine"
	"github.com/JSLEEKR/cocoindex-go/pkg/pipeline"
	"github.com/JSLEEKR/cocoindex-go/pkg/store"
	"github.com/JSLEEKR/cocoindex-go/pkg/transform"
)

const version = "1.0.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	switch cmd {
	case "run":
		cmdRun(os.Args[2:])
	case "status":
		cmdStatus(os.Args[2:])
	case "reset":
		cmdReset(os.Args[2:])
	case "version":
		cmdVersion()
	case "demo":
		cmdDemo()
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("cocoindex-go - Incremental data transformation pipeline")
	fmt.Println()
	fmt.Println("Usage:")
	fmt.Println("  cocoindex-go <command> [options]")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  run       Run a pipeline (uses demo pipeline if no config)")
	fmt.Println("  status    Show pipeline status")
	fmt.Println("  reset     Reset pipeline state")
	fmt.Println("  version   Show version information")
	fmt.Println("  demo      Run the built-in demo pipeline")
	fmt.Println("  help      Show this help message")
	fmt.Println()
	fmt.Println("Options:")
	fmt.Println("  --state <path>    Path to state file for persistence")
	fmt.Println("  --json            Output in JSON format")
}

func createDemoEngine(statePath string) (*engine.Engine, error) {
	var opts store.Options
	if statePath != "" {
		opts.PersistPath = statePath
	}
	s := store.New(opts)
	eng := engine.New(s)

	// Build a demo pipeline that processes text documents.
	p, err := pipeline.NewBuilder("text-processor").
		WithStore(s).
		Source("documents", func() ([]transform.Record, error) {
			return []transform.Record{
				{"id": "doc1", "title": "Go Concurrency", "content": "Go provides goroutines for concurrent execution. Channels enable safe communication between goroutines. Select statements multiplex channel operations."},
				{"id": "doc2", "title": "Go Interfaces", "content": "Interfaces in Go are satisfied implicitly. Any type that implements all methods satisfies the interface. This enables powerful abstractions."},
				{"id": "doc3", "title": "Go Testing", "content": "Go has built-in testing support. Tests are in _test.go files. The testing package provides benchmarks and examples."},
			}, nil
		}).
		Transform(transform.NewSplit("content", ". ")).
		Collect("id").
		Export("stdout", func(records []transform.Record) error {
			for _, rec := range records {
				fmt.Printf("  [%v] %v\n", rec["id"], truncate(fmt.Sprintf("%v", rec["chunk"]), 60))
			}
			return nil
		}).
		Build()
	if err != nil {
		return nil, fmt.Errorf("build demo pipeline: %w", err)
	}

	if err := eng.Register(p); err != nil {
		return nil, fmt.Errorf("register pipeline: %w", err)
	}
	return eng, nil
}

func cmdRun(args []string) {
	statePath := extractFlag(args, "--state")
	eng, err := createDemoEngine(statePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	if statePath != "" {
		_ = eng.Load()
	}

	pipelineName := "text-processor"
	if len(args) > 0 && !strings.HasPrefix(args[0], "--") {
		pipelineName = args[0]
	}

	fmt.Printf("Running pipeline %q...\n", pipelineName)
	stats, err := eng.Run(pipelineName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	if hasFlag(args, "--json") {
		data, _ := json.MarshalIndent(stats, "", "  ")
		fmt.Println(string(data))
	} else {
		fmt.Printf("\nPipeline %q completed in %v\n", pipelineName, stats.Duration)
		fmt.Printf("  Records: %d | Inserts: %d | Updates: %d | Skips: %d | Deletes: %d\n",
			stats.TotalRecords, stats.Inserts, stats.Updates, stats.Skips, stats.Deletes)
		fmt.Printf("  Stages: %d | Reprocesses: %d\n", stats.StagesRun, stats.Reprocesses)
	}

	if statePath != "" {
		if err := eng.Save(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to save state: %v\n", err)
		}
	}
}

func cmdStatus(args []string) {
	statePath := extractFlag(args, "--state")
	eng, err := createDemoEngine(statePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	if statePath != "" {
		_ = eng.Load()
	}

	infos := eng.List()

	if hasFlag(args, "--json") {
		data, _ := json.MarshalIndent(infos, "", "  ")
		fmt.Println(string(data))
		return
	}

	if len(infos) == 0 {
		fmt.Println("No pipelines registered.")
		return
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tSTATUS\tSTAGES\tTRACKED\tLAST RUN")
	for _, info := range infos {
		lastRun := "never"
		if !info.LastRun.IsZero() {
			lastRun = info.LastRun.Format("2006-01-02 15:04:05")
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n", info.Name, info.Status, info.Stages, info.TrackedRows, lastRun)
	}
	w.Flush()
}

func cmdReset(args []string) {
	statePath := extractFlag(args, "--state")
	eng, err := createDemoEngine(statePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	pipelineName := "text-processor"
	if len(args) > 0 && !strings.HasPrefix(args[0], "--") {
		pipelineName = args[0]
	}

	if err := eng.Reset(pipelineName); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Pipeline %q state reset.\n", pipelineName)

	if statePath != "" {
		if err := eng.Save(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to save state: %v\n", err)
		}
	}
}

func cmdVersion() {
	fmt.Printf("cocoindex-go v%s\n", version)
	fmt.Println("Incremental data transformation pipeline")
	fmt.Println("https://github.com/JSLEEKR/cocoindex-go")
}

func cmdDemo() {
	fmt.Println("=== CocoIndex-Go Demo ===")
	fmt.Println()
	fmt.Println("Building pipeline: source -> split -> collect -> export")
	fmt.Println()

	eng, err := createDemoEngine("")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	// First run: all inserts.
	fmt.Println("--- First Run (all new data) ---")
	stats1, err := eng.Run("text-processor")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("  Inserts: %d, Skips: %d\n\n", stats1.Inserts, stats1.Skips)

	// Second run: all skips (data unchanged).
	fmt.Println("--- Second Run (no changes, should skip) ---")
	stats2, err := eng.Run("text-processor")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("  Inserts: %d, Skips: %d\n\n", stats2.Inserts, stats2.Skips)

	fmt.Println("Demo complete. CDC detected no changes on second run.")
}

func extractFlag(args []string, flag string) string {
	for i, a := range args {
		if a == flag && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func hasFlag(args []string, flag string) bool {
	for _, a := range args {
		if a == flag {
			return true
		}
	}
	return false
}

func truncate(s string, maxLen int) string {
	runes := []rune(s)
	if len(runes) <= maxLen {
		return s
	}
	return string(runes[:maxLen-3]) + "..."
}
