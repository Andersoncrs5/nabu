package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

func main() {
	nodes := flag.String("nodes", "http://localhost:8001,http://localhost:8002,http://localhost:8003", "URLs dos nós, separadas por vírgula")
	rate := flag.Int("rate", 50, "operações por segundo")
	workers := flag.Int("workers", 16, "requisições simultâneas no máximo")
	keys := flag.Int("keys", 1000, "tamanho do espaço de chaves")
	reads := flag.Float64("reads", 0.7, "fração de GETs")
	deletes := flag.Float64("deletes", 0.05, "fração de DELETEs (o resto é PUT)")
	duration := flag.Duration("duration", 0, "tempo total (0 = até Ctrl+C)")
	flag.Parse()

	if *rate <= 0 || *workers <= 0 {
		fmt.Fprintln(os.Stderr, "nabu-load: -rate e -workers precisam ser > 0")
		os.Exit(2)
	}
	urls := strings.Split(*nodes, ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	client := &http.Client{Timeout: 5 * time.Second}
	st := newStats()

	jobs := make(chan struct{})
	var wg sync.WaitGroup
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				st.add(doOne(ctx, client, urls, *keys, *reads, *deletes))
			}
		}()
	}

	tick := time.NewTicker(time.Second / time.Duration(*rate))
	defer tick.Stop()
	report := time.NewTicker(5 * time.Second)
	defer report.Stop()

	fmt.Printf("nabu-load: %d ops/s em %v (Ctrl+C para parar)\n", *rate, urls)
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-report.C:
			st.flush()
		case <-tick.C:
			select {
			case jobs <- struct{}{}:
			default:
				st.drop()
			}
		}
	}
	close(jobs)
	wg.Wait()
	st.flush()
}

type sample struct {
	outcome string
	latency time.Duration
}

func doOne(ctx context.Context, c *http.Client, urls []string, keys int, reads, deletes float64) sample {
	base := urls[rand.IntN(len(urls))]
	url := fmt.Sprintf("%s/kv/key-%d", base, rand.IntN(keys))

	var req *http.Request
	var err error
	switch p := rand.Float64(); {
	case p < reads:
		req, err = http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	case p < reads+deletes:
		req, err = http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	default:
		body := strings.NewReader(fmt.Sprintf("v-%d", rand.Int64()))
		req, err = http.NewRequestWithContext(ctx, http.MethodPut, url, body)
	}
	if err != nil {
		return sample{outcome: "build-error"}
	}

	start := time.Now()
	resp, err := c.Do(req)
	lat := time.Since(start)
	if err != nil {
		if ctx.Err() != nil {
			return sample{outcome: "canceled"}
		}
		return sample{outcome: req.Method + " net-error", latency: lat}
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return sample{outcome: fmt.Sprintf("%s %d", req.Method, resp.StatusCode), latency: lat}
}

type stats struct {
	mu      sync.Mutex
	counts  map[string]int
	lats    []time.Duration
	dropped int
}

func newStats() *stats { return &stats{counts: map[string]int{}} }

func (s *stats) add(x sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if x.outcome == "canceled" {
		return
	}
	s.counts[x.outcome]++
	if x.latency > 0 {
		s.lats = append(s.lats, x.latency)
	}
}

func (s *stats) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropped++
}

func (s *stats) flush() {
	s.mu.Lock()
	defer s.mu.Unlock()

	keys := make([]string, 0, len(s.counts))
	for k := range s.counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, s.counts[k]))
	}

	p50, p99 := percentile(s.lats, 0.50), percentile(s.lats, 0.99)
	fmt.Printf("%s  %s  dropped=%d  p50=%v p99=%v\n",
		time.Now().Format("15:04:05"), strings.Join(parts, " "), s.dropped,
		p50.Round(time.Microsecond), p99.Round(time.Microsecond))

	s.counts = map[string]int{}
	s.lats = s.lats[:0]
	s.dropped = 0
}

func percentile(d []time.Duration, q float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sorted := slices.Clone(d)
	slices.Sort(sorted)
	return sorted[int(float64(len(sorted)-1)*q)]
}