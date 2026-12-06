// Command loadgen drives the public ingestion API at a configured rate and
// reports latency and status-code distributions. It intentionally depends only
// on the HTTP contract, so it can also test deployments it did not build.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/domain"
)

type options struct {
	url         string
	rate        float64
	duration    time.Duration
	count       int
	concurrency int
	timeout     time.Duration
	source      string
	apiKey      string
	jsonOutput  bool
	skipHealth  bool
}

type job struct {
	index       int
	eventType   domain.EventType
	severity    int
	description string
	latitude    float64
	longitude   float64
}

type sample struct {
	status  int
	latency time.Duration
	err     error
}

type collector struct {
	mu         sync.Mutex
	statuses   map[int]int
	latencies  []time.Duration
	errorMsgs  []string
	transport  int
	created    int
	duplicated int
	failed     int
}

func newCollector() *collector {
	return &collector{statuses: map[int]int{}}
}

func (c *collector) add(s sample) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.latencies = append(c.latencies, s.latency)
	if s.err != nil {
		c.transport++
		c.failed++
		if len(c.errorMsgs) < 20 {
			c.errorMsgs = append(c.errorMsgs, s.err.Error())
		}
		return
	}
	c.statuses[s.status]++
	switch {
	case s.status == http.StatusAccepted:
		c.created++
	case s.status == http.StatusOK:
		c.duplicated++
	case s.status >= 400:
		c.failed++
		if len(c.errorMsgs) < 20 {
			c.errorMsgs = append(c.errorMsgs, fmt.Sprintf("HTTP %d", s.status))
		}
	}
}

type report struct {
	Target        string             `json:"target"`
	Source        string             `json:"source"`
	Planned       int                `json:"planned"`
	Completed     int                `json:"completed"`
	Created       int                `json:"created"`
	Duplicates    int                `json:"duplicates"`
	Failed        int                `json:"failed"`
	TransportErrs int                `json:"transport_errors"`
	Statuses      map[string]int     `json:"statuses"`
	DurationS     float64            `json:"duration_seconds"`
	Throughput    float64            `json:"throughput_rps"`
	LatencyMs     map[string]float64 `json:"latency_ms"`
	Errors        []string           `json:"errors,omitempty"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run() error {
	var opt options
	flag.StringVar(&opt.url, "url", envOr("ATLAS_API_URL", "http://localhost:8080"), "API base URL")
	flag.Float64Var(&opt.rate, "rate", 20, "target requests per second")
	flag.DurationVar(&opt.duration, "duration", 30*time.Second, "test duration")
	flag.IntVar(&opt.count, "count", 0, "exact request count (overrides duration)")
	flag.IntVar(&opt.concurrency, "concurrency", 16, "concurrent HTTP requests")
	flag.DurationVar(&opt.timeout, "timeout", 10*time.Second, "per-request timeout")
	flag.StringVar(&opt.source, "source", "loadgen", "event source label")
	flag.StringVar(&opt.apiKey, "api-key", envOr("ATLAS_API_KEY", ""), "API key for Authorization: Bearer")
	flag.BoolVar(&opt.jsonOutput, "json", false, "print a JSON report")
	flag.BoolVar(&opt.skipHealth, "skip-health", false, "skip the preflight health check")
	flag.Parse()

	opt.url = strings.TrimRight(opt.url, "/")
	if opt.rate <= 0 {
		return errors.New("rate must be greater than zero")
	}
	if opt.duration <= 0 && opt.count <= 0 {
		return errors.New("duration must be positive when count is not set")
	}
	if opt.concurrency < 1 {
		return errors.New("concurrency must be at least 1")
	}
	if opt.source == "" {
		return errors.New("source must not be empty")
	}

	total := opt.count
	if total <= 0 {
		total = int(opt.rate * opt.duration.Seconds())
		if total < 1 {
			total = 1
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{
		Timeout: opt.timeout,
		Transport: &http.Transport{
			MaxIdleConns:        opt.concurrency * 2,
			MaxIdleConnsPerHost: opt.concurrency * 2,
			MaxConnsPerHost:     opt.concurrency * 2,
			DisableCompression:  true,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	defer client.CloseIdleConnections()

	if !opt.skipHealth {
		if err := health(ctx, client, opt.url); err != nil {
			return fmt.Errorf("preflight health check: %w", err)
		}
	}

	runID := uuid.NewString()[:8]
	source := opt.source + "-" + runID
	jobs := make(chan job)
	results := newCollector()
	var wg sync.WaitGroup
	started := time.Now()

	for i := 0; i < opt.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				results.add(sendOne(ctx, client, opt.url, source, opt.apiKey, item))
			}
		}()
	}

	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(os.Getpid())))
	descriptions := map[domain.EventType]string{
		domain.TypeRoadClosure:               "Load test lane closure",
		domain.TypeTransitDelay:              "Load test transit delay",
		domain.TypePowerOutage:               "Load test power interruption",
		domain.TypeSevereWeather:             "Load test weather advisory",
		domain.TypeAccessibilityObstruction:  "Load test accessibility obstruction",
		domain.TypeInfrastructureMaintenance: "Load test infrastructure maintenance",
		domain.TypeEmergencyDisruption:       "Load test emergency disruption",
	}
	producerErr := produce(ctx, opt.rate, total, func(index int) job {
		eventType := domain.AllEventTypes[index%len(domain.AllEventTypes)]
		return job{
			index:       index,
			eventType:   eventType,
			severity:    1 + index%5,
			description: descriptions[eventType],
			latitude:    47.58 + rng.Float64()*0.09,
			longitude:   -122.37 + rng.Float64()*0.09,
		}
	}, jobs)
	close(jobs)
	wg.Wait()
	elapsed := time.Since(started)

	results.mu.Lock()
	rep := buildReport(opt.url, source, total, elapsed, results)
	results.mu.Unlock()
	if opt.jsonOutput {
		encoded, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(encoded))
	} else {
		printReport(rep)
	}
	if producerErr != nil && !errors.Is(producerErr, context.Canceled) {
		return producerErr
	}
	if results.transport > 0 || results.statuses[http.StatusInternalServerError] > 0 || results.statuses[http.StatusBadGateway] > 0 || results.statuses[http.StatusServiceUnavailable] > 0 {
		return fmt.Errorf("%d request(s) failed", results.transport+results.statuses[http.StatusInternalServerError]+results.statuses[http.StatusBadGateway]+results.statuses[http.StatusServiceUnavailable])
	}
	return nil
}

func produce(ctx context.Context, rate float64, total int, makeJob func(int) job, jobs chan<- job) error {
	interval := time.Duration(float64(time.Second) / rate)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// Allow the first request immediately, then release one per tick.
	for i := 0; i < total; i++ {
		if i > 0 {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		select {
		case jobs <- makeJob(i):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func sendOne(ctx context.Context, client *http.Client, baseURL, source, apiKey string, item job) sample {
	runLabel, err := json.Marshal(source)
	if err != nil {
		return sample{err: err}
	}
	input := domain.CreateEventInput{
		ID:          uuid.NewString(),
		Type:        string(item.eventType),
		Source:      source,
		Severity:    item.severity,
		Description: fmt.Sprintf("%s #%d", item.description, item.index+1),
		Latitude:    item.latitude,
		Longitude:   item.longitude,
		Attributes: map[string]json.RawMessage{
			"loadgen_run": runLabel,
		},
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return sample{err: err}
	}
	reqCtx, cancel := context.WithTimeout(ctx, client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+"/api/v1/events", bytes.NewReader(payload))
	if err != nil {
		return sample{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "atlasstream-loadgen/1.0")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	started := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(started)
	if err != nil {
		return sample{latency: latency, err: err}
	}
	_, copyErr := io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	closeErr := resp.Body.Close()
	if copyErr != nil {
		return sample{latency: latency, err: copyErr}
	}
	if closeErr != nil {
		return sample{latency: latency, err: closeErr}
	}
	return sample{status: resp.StatusCode, latency: latency}
}

func health(ctx context.Context, client *http.Client, baseURL string) error {
	healthCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(healthCtx, http.MethodGet, baseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func buildReport(target, source string, planned int, elapsed time.Duration, c *collector) report {
	latencies := append([]time.Duration(nil), c.latencies...)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	statuses := make(map[string]int, len(c.statuses))
	for status, count := range c.statuses {
		statuses[fmt.Sprint(status)] = count
	}
	return report{
		Target:        target,
		Source:        source,
		Planned:       planned,
		Completed:     len(latencies),
		Created:       c.created,
		Duplicates:    c.duplicated,
		Failed:        c.failed,
		TransportErrs: c.transport,
		Statuses:      statuses,
		DurationS:     elapsed.Seconds(),
		Throughput:    float64(len(latencies)) / elapsed.Seconds(),
		LatencyMs: map[string]float64{
			"p50": percentile(latencies, 0.50),
			"p95": percentile(latencies, 0.95),
			"p99": percentile(latencies, 0.99),
			"max": percentile(latencies, 1.0),
		},
		Errors: append([]string(nil), c.errorMsgs...),
	}
}

func percentile(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(q * float64(len(sorted)-1))
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return float64(sorted[index].Microseconds()) / 1000
}

func printReport(r report) {
	fmt.Printf("AtlasStream load test\n")
	fmt.Printf("  target        %s\n", r.Target)
	fmt.Printf("  source        %s\n", r.Source)
	fmt.Printf("  planned       %d\n", r.Planned)
	fmt.Printf("  completed     %d in %.2fs (%.1f req/s)\n", r.Completed, r.DurationS, r.Throughput)
	fmt.Printf("  created       %d\n", r.Created)
	fmt.Printf("  duplicates    %d\n", r.Duplicates)
	fmt.Printf("  failed        %d (transport: %d)\n", r.Failed, r.TransportErrs)
	fmt.Printf("  status codes  ")
	keys := make([]string, 0, len(r.Statuses))
	for status := range r.Statuses {
		keys = append(keys, status)
	}
	sort.Strings(keys)
	for i, status := range keys {
		if i > 0 {
			fmt.Print("  ")
		}
		fmt.Printf("%s=%d", status, r.Statuses[status])
	}
	fmt.Println()
	fmt.Printf("  latency ms    p50=%.1f p95=%.1f p99=%.1f max=%.1f\n",
		r.LatencyMs["p50"], r.LatencyMs["p95"], r.LatencyMs["p99"], r.LatencyMs["max"])
	for _, msg := range r.Errors {
		fmt.Printf("  error         %s\n", msg)
	}
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
