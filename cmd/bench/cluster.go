package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Hyowon-A/goflow/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	consumerGroup     = "bench-workers"
	workerPoolSize    = 4
	apiPoolSize       = 16
	faultLease        = 5 * time.Second
	faultRecoveryTick = time.Second
)

type process struct {
	name, url string
	cmd       *exec.Cmd
	exited    chan struct{}
	crashes   bool
}

type cluster struct {
	db         *pgxpool.Pool
	redis      *redis.Client
	stream     string
	workDir    string
	api        *process
	workers    []*process
	workflowID string
}

func startCluster(ctx context.Context, o options) (_ *cluster, err error) {
	c := &cluster{stream: fmt.Sprintf("goflow:bench:%d", time.Now().UnixNano())}
	defer func() {
		if err != nil {
			c.stop()
		}
	}()
	if c.db, err = testdb.Open(ctx, "bench"); err != nil {
		return nil, fmt.Errorf("create bench database: %w", err)
	}
	c.redis = redis.NewClient(&redis.Options{Addr: o.redisAddr})
	if err = c.redis.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("connect Redis: %w", err)
	}
	if _, err = c.db.Exec(ctx, `
		CREATE TABLE bench_executions (task_run_id uuid NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp());
		CREATE TABLE bench_effects (task_run_id uuid PRIMARY KEY);
	`); err != nil {
		return nil, fmt.Errorf("create bench tables: %w", err)
	}
	// Processes run outside the repository so its .env cannot change the setup.
	if c.workDir, err = os.MkdirTemp("", "goflow-bench-"); err != nil {
		return nil, err
	}

	if c.api, err = c.start(o, "api", "api", apiPoolSize, "HTTP_PORT"); err != nil {
		return nil, err
	}
	for i := range o.Workers {
		var env []string
		if o.injectsFaults() {
			env = append(env,
				"WORKER_LEASE_DURATION="+faultLease.String(),
				"WORKER_HEARTBEAT_INTERVAL=1s",
				"WORKER_RECOVERY_INTERVAL="+faultRecoveryTick.String(),
			)
			if i < o.Crash && o.Scenario != "kill_workers" {
				env = append(env, "GOFLOW_FAULT="+o.Scenario)
			}
		}
		worker, startErr := c.start(o, "worker", fmt.Sprintf("bench-worker-%d", i+1), workerPoolSize, "WORKER_METRICS_PORT", env...)
		if startErr != nil {
			return nil, startErr
		}
		worker.crashes = i < o.Crash
		c.workers = append(c.workers, worker)
	}
	for _, p := range append([]*process{c.api}, c.workers...) {
		if err = p.waitHealthy(ctx); err != nil {
			return nil, err
		}
	}
	return c, c.createDiamond(ctx, o)
}

func (c *cluster) start(o options, binary, name string, poolSize int, portVar string, env ...string) (*process, error) {
	path, err := filepath.Abs(filepath.Join(o.binDir, binary))
	if err != nil {
		return nil, err
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	rawURL, err := testdb.URL("bench")
	if err != nil {
		return nil, err
	}
	dbURL, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	query := dbURL.Query()
	query.Set("pool_max_conns", strconv.Itoa(poolSize))
	dbURL.RawQuery = query.Encode()

	logFile, err := os.Create(filepath.Join(c.workDir, name+".log"))
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	cmd := exec.Command(path)
	cmd.Dir = c.workDir
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.Env = append([]string{
		"DATABASE_URL=" + dbURL.String(),
		"REDIS_ADDR=" + o.redisAddr,
		"QUEUE_STREAM_NAME=" + c.stream,
		"QUEUE_CONSUMER_GROUP=" + consumerGroup,
		"WORKER_ID=" + name,
		portVar + "=" + port,
	}, env...)
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	p := &process{name: name, url: "http://127.0.0.1:" + port, cmd: cmd, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(p.exited)
	}()
	return p, nil
}

func freePort() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer listener.Close()
	return strconv.Itoa(listener.Addr().(*net.TCPAddr).Port), nil
}

func (p *process) running() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

func (p *process) waitHealthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"/health", nil)
		if err != nil {
			return err
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-p.exited:
			return fmt.Errorf("%s exited during startup", p.name)
		case <-ctx.Done():
			return fmt.Errorf("%s did not become healthy: %w", p.name, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// stop shuts everything down and removes the Redis stream. Logs stay in workDir.
func (c *cluster) stop() {
	processes := c.workers
	if c.api != nil {
		processes = append(processes, c.api)
	}
	for _, p := range processes {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
	}
	for _, p := range processes {
		select {
		case <-p.exited:
		case <-time.After(10 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.exited
		}
	}
	if c.redis != nil {
		_ = c.redis.Del(context.Background(), c.stream).Err()
		_ = c.redis.Close()
	}
	if c.db != nil {
		c.db.Close()
	}
}

func (c *cluster) post(ctx context.Context, path string, body any) (string, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.api.url+path, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("POST %s: %s: %s", path, response.Status, data)
	}
	var created struct {
		ID string `json:"id"`
	}
	return created.ID, json.Unmarshal(data, &created)
}

// createDiamond defines A -> B, C -> D with three attempts per task.
func (c *cluster) createDiamond(ctx context.Context, o options) error {
	executor := "sleep"
	if o.injectsFaults() {
		executor = "bench_effect"
	}
	var err error
	if c.workflowID, err = c.post(ctx, "/workflows", map[string]any{"name": "bench"}); err != nil {
		return err
	}
	base := "/workflows/" + c.workflowID
	ids := map[string]string{}
	for _, name := range []string{"A", "B", "C", "D"} {
		if ids[name], err = c.post(ctx, base+"/tasks", map[string]any{
			"name": name, "executor_type": executor,
			"config": map[string]any{"duration": o.TaskDuration.String(), "retry": map[string]any{"max_attempts": 3}},
		}); err != nil {
			return err
		}
	}
	for _, edge := range []string{"AB", "AC", "BD", "CD"} {
		if _, err = c.post(ctx, base+"/dependencies", map[string]any{
			"predecessor_task_id": ids[edge[:1]], "successor_task_id": ids[edge[1:]],
		}); err != nil {
			return err
		}
	}
	var configured int
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE config->'retry'->>'max_attempts' = '3'`).Scan(&configured); err != nil {
		return err
	}
	if configured != 4 {
		return errors.New("max_attempts=3 was not stored for every task")
	}
	return nil
}

// workerCounters sums metrics from the workers that are still running.
func (c *cluster) workerCounters(ctx context.Context) (map[string]int64, error) {
	totals := map[string]int64{}
	for _, name := range []string{
		"goflow_worker_messages_reclaimed_total", "goflow_worker_duplicate_messages_total", "goflow_worker_lease_recoveries_total",
	} {
		totals[name] = 0
	}
	for _, p := range c.workers {
		if !p.running() {
			continue
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"/metrics", nil)
		if err != nil {
			return nil, err
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			return nil, err
		}
		for line := range strings.Lines(string(data)) {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				continue
			}
			if _, wanted := totals[fields[0]]; wanted {
				value, err := strconv.ParseInt(fields[1], 10, 64)
				if err != nil {
					return nil, err
				}
				totals[fields[0]] += value
			}
		}
	}
	return totals, nil
}
