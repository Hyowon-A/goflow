// Command bench measures GoFlow by running the real api and worker binaries
// against a disposable database and Redis stream. It only submits runs over HTTP
// and observes; all scheduling and recovery is done by the processes under test.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"
)

type options struct {
	Scenario     string        `json:"scenario"`
	Runs         int           `json:"runs"`
	Repeat       int           `json:"repeat"`
	Warmup       int           `json:"warmup_runs"`
	Workers      int           `json:"workers"`
	Crash        int           `json:"workers_crashed"`
	Concurrency  int           `json:"concurrency"`
	TaskDuration time.Duration `json:"task_duration_ns"`
	Timeout      time.Duration `json:"timeout_ns"`
	binDir       string
	redisAddr    string
}

func (o options) injectsFaults() bool { return o.Scenario != "scale" }

func main() {
	var o options
	flag.StringVar(&o.Scenario, "scenario", "scale", "scale, after_receive, after_outbox_claim or kill_workers")
	flag.IntVar(&o.Runs, "runs", 25, "workflow runs per repetition, four tasks each")
	flag.IntVar(&o.Repeat, "repeat", 1, "measured repetitions")
	flag.IntVar(&o.Warmup, "warmup", 0, "unmeasured runs first")
	flag.IntVar(&o.Workers, "workers", 4, "worker processes")
	flag.IntVar(&o.Crash, "crash", 0, "how many of the workers crash")
	flag.IntVar(&o.Concurrency, "concurrency", 16, "workflow runs in flight")
	flag.DurationVar(&o.TaskDuration, "task-duration", 10*time.Millisecond, "work time per task")
	flag.DurationVar(&o.Timeout, "timeout", 5*time.Minute, "limit for the whole experiment")
	flag.StringVar(&o.binDir, "bin", "bin", "directory with the api and worker binaries")
	flag.StringVar(&o.redisAddr, "redis", "localhost:6379", "Redis address")
	flag.Parse()

	if !slices.Contains([]string{"scale", "after_receive", "after_outbox_claim", "kill_workers"}, o.Scenario) ||
		o.Runs < 1 || o.Repeat < 1 || o.Warmup < 0 || o.Concurrency < 1 || o.Crash < 0 || o.Crash >= o.Workers ||
		o.injectsFaults() != (o.Crash > 0) || (o.injectsFaults() && (o.Repeat != 1 || o.Runs > 250)) {
		log.Fatal("invalid flags: fault scenarios need 1 <= crash < workers, repeat=1 and at most 250 runs (1000 tasks)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()

	result, err := run(ctx, o)
	if result != nil {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		_ = encoder.Encode(result)
	}
	if err != nil {
		stop()
		fmt.Fprintf(os.Stderr, "bench failed: %v\n", err)
		os.Exit(1)
	}
}
