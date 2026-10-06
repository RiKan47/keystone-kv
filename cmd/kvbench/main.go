// kvbench runs a small RESP2 SET/GET workload against a Keystone-compatible server.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type config struct {
	Addr       string        `json:"addr"`
	Clients    int           `json:"clients"`
	Requests   int           `json:"requested"`
	Keys       int           `json:"keys"`
	ValueBytes int           `json:"value_bytes"`
	WritePct   int           `json:"write_percent"`
	Seed       int64         `json:"seed"`
	Timeout    time.Duration `json:"timeout"`
}

type result struct {
	Requested      int     `json:"requested"`
	Completed      int     `json:"completed"`
	Reads          int     `json:"reads"`
	Writes         int     `json:"writes"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
	OpsPerSecond   float64 `json:"ops_per_second"`
	P50Millis      float64 `json:"p50_ms"`
	P95Millis      float64 `json:"p95_ms"`
	P99Millis      float64 `json:"p99_ms"`
	GOOS           string  `json:"goos"`
	GOARCH         string  `json:"goarch"`
	GoVersion      string  `json:"go_version"`
	Seed           int64   `json:"seed"`
	Clients        int     `json:"clients"`
	Keys           int     `json:"keys"`
	ValueBytes     int     `json:"value_bytes"`
	WritePercent   int     `json:"write_percent"`
	TimeoutMillis  float64 `json:"timeout_ms"`
}

type workerResult struct {
	completed int
	reads     int
	writes    int
	latencies []time.Duration
	err       error
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.Addr, "addr", "127.0.0.1:6380", "server address")
	flag.IntVar(&cfg.Clients, "clients", 8, "number of client connections (1..128)")
	flag.IntVar(&cfg.Requests, "requests", 20000, "total commands across all clients (1..1000000)")
	flag.IntVar(&cfg.Keys, "keys", 1000, "number of preloaded keys")
	flag.IntVar(&cfg.ValueBytes, "value-bytes", 128, "value size in bytes (1..1048576)")
	flag.IntVar(&cfg.WritePct, "write-percent", 20, "percentage of timed commands that are SETs (0..100)")
	flag.Int64Var(&cfg.Seed, "seed", 47, "random workload seed")
	flag.DurationVar(&cfg.Timeout, "timeout", 5*time.Second, "per-command I/O timeout")
	flag.Parse()
	if flag.NArg() != 0 {
		fatalf("unexpected positional arguments")
	}
	if err := validate(cfg); err != nil {
		fatalf("%v", err)
	}

	value := strings.Repeat("x", cfg.ValueBytes)
	if err := preload(cfg, value); err != nil {
		fatalf("preload: %v", err)
	}

	started := time.Now()
	parts := make([]int, cfg.Clients)
	for i := range parts {
		parts[i] = cfg.Requests / cfg.Clients
		if i < cfg.Requests%cfg.Clients {
			parts[i]++
		}
	}
	results := make(chan workerResult, cfg.Clients)
	var wg sync.WaitGroup
	for i, n := range parts {
		if n == 0 {
			continue
		}
		wg.Add(1)
		go func(id, count int) {
			defer wg.Done()
			results <- runWorker(cfg, id, count, value)
		}(i, n)
	}
	wg.Wait()
	close(results)
	elapsed := time.Since(started)

	out := result{
		Requested: cfg.Requests, ElapsedSeconds: elapsed.Seconds(),
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(),
		Seed: cfg.Seed, Clients: cfg.Clients, Keys: cfg.Keys,
		ValueBytes: cfg.ValueBytes, WritePercent: cfg.WritePct,
		TimeoutMillis: float64(cfg.Timeout) / float64(time.Millisecond),
	}
	var firstErr error
	var latencies []time.Duration
	for wr := range results {
		out.Completed += wr.completed
		out.Reads += wr.reads
		out.Writes += wr.writes
		latencies = append(latencies, wr.latencies...)
		if firstErr == nil && wr.err != nil {
			firstErr = wr.err
		}
	}
	if elapsed > 0 {
		out.OpsPerSecond = float64(out.Completed) / elapsed.Seconds()
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	out.P50Millis = percentileMillis(latencies, .50)
	out.P95Millis = percentileMillis(latencies, .95)
	out.P99Millis = percentileMillis(latencies, .99)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fatalf("write JSON: %v", err)
	}
	if firstErr != nil {
		fatalf("workload failed after %d/%d completed commands: %v", out.Completed, cfg.Requests, firstErr)
	}
	if out.Completed != cfg.Requests {
		fatalf("workload completed %d of %d commands", out.Completed, cfg.Requests)
	}
}

func validate(c config) error {
	if c.Timeout <= 0 {
		return errors.New("-timeout must be positive")
	}
	if strings.TrimSpace(c.Addr) == "" {
		return errors.New("-addr must not be empty")
	}
	if c.Clients < 1 || c.Clients > 128 {
		return errors.New("-clients must be between 1 and 128")
	}
	if c.Requests < 1 || c.Requests > 1_000_000 {
		return errors.New("-requests must be between 1 and 1000000")
	}
	if c.Keys < 1 || c.Keys > 1_000_000 {
		return errors.New("-keys must be between 1 and 1000000")
	}
	if c.ValueBytes < 1 || c.ValueBytes > 1<<20 {
		return errors.New("-value-bytes must be between 1 and 1048576")
	}
	if c.WritePct < 0 || c.WritePct > 100 {
		return errors.New("-write-percent must be between 0 and 100")
	}
	return nil
}

func preload(c config, value string) error {
	conn, err := net.DialTimeout("tcp", c.Addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	for i := 0; i < c.Keys; i++ {
		if err := conn.SetDeadline(time.Now().Add(c.Timeout)); err != nil {
			return err
		}
		if err := exchangeSet(br, bw, keyName(i), value); err != nil {
			return fmt.Errorf("key %d: %w", i, err)
		}
	}
	return nil
}

func runWorker(c config, id, count int, value string) workerResult {
	wr := workerResult{latencies: make([]time.Duration, 0, count)}
	conn, err := net.DialTimeout("tcp", c.Addr, 5*time.Second)
	if err != nil {
		wr.err = err
		return wr
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	rng := rand.New(rand.NewSource(c.Seed + int64(id)*1_000_003))
	for i := 0; i < count; i++ {
		if err := conn.SetDeadline(time.Now().Add(c.Timeout)); err != nil {
			wr.err = err
			return wr
		}
		key := keyName(rng.Intn(c.Keys))
		isWrite := rng.Intn(100) < c.WritePct
		start := time.Now()
		if isWrite {
			err = exchangeSet(br, bw, key, value)
		} else {
			err = exchangeGet(br, bw, key, value)
		}
		latency := time.Since(start)
		if err != nil {
			wr.err = fmt.Errorf("client %d command %d: %w", id, i+1, err)
			return wr
		}
		wr.completed++
		wr.latencies = append(wr.latencies, latency)
		if isWrite {
			wr.writes++
		} else {
			wr.reads++
		}
	}
	return wr
}

func keyName(i int) string { return "kvbench:" + strconv.Itoa(i) }

func exchangeSet(br *bufio.Reader, bw *bufio.Writer, key, value string) error {
	if _, err := fmt.Fprintf(bw, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(value), value); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	line, err := readLine(br)
	if err != nil {
		return err
	}
	if line != "+OK" {
		return fmt.Errorf("SET expected +OK, got %q", line)
	}
	return nil
}

func exchangeGet(br *bufio.Reader, bw *bufio.Writer, key, expected string) error {
	if _, err := fmt.Fprintf(bw, "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(key), key); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	header, err := readLine(br)
	if err != nil {
		return err
	}
	if len(header) == 0 || header[0] != '$' {
		return fmt.Errorf("GET expected bulk string, got %q", header)
	}
	n, err := strconv.Atoi(header[1:])
	if err != nil || n != len(expected) {
		return fmt.Errorf("GET expected %d-byte value, got header %q", len(expected), header)
	}
	payload := make([]byte, n+2)
	if _, err := io.ReadFull(br, payload); err != nil {
		return err
	}
	if payload[n] != '\r' || payload[n+1] != '\n' || string(payload[:n]) != expected {
		return errors.New("GET returned unexpected payload")
	}
	return nil
}

func readLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadSlice('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || len(line) > 64 || string(line[len(line)-2:]) != "\r\n" {
		return "", errors.New("invalid RESP line ending")
	}
	return string(line[:len(line)-2]), nil
}

func percentileMillis(values []time.Duration, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	idx := int(math.Ceil(float64(len(values))*p)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return float64(values[idx]) / float64(time.Millisecond)
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "kvbench: "+format+"\n", args...)
	os.Exit(1)
}
