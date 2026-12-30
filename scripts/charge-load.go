package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	gateway := getenv("GATEWAY_URL", "http://localhost:8080")
	apiKey := getenv("DEMO_API_KEY", "demo-api-key")
	n := 800
	concurrency := 20

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 128,
		},
	}

	lat := make([]float64, n)
	var success atomic.Int64
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			body := []byte(fmt.Sprintf(`{"amount_cents":100,"currency":"USD","card_fingerprint":"fp_bench_%d"}`, i%17))
			req, _ := http.NewRequest(http.MethodPost, gateway+"/v1/charges", bytes.NewReader(body))
			req.Header.Set("X-API-Key", apiKey)
			req.Header.Set("Idempotency-Key", fmt.Sprintf("go-bench-%d-%d", time.Now().UnixNano(), i))
			req.Header.Set("Content-Type", "application/json")
			t0 := time.Now()
			resp, err := client.Do(req)
			lat[i] = float64(time.Since(t0).Microseconds()) / 1000.0
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == 200 || resp.StatusCode == 201 {
				success.Add(1)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	sort.Float64s(lat)
	summary := map[string]any{
		"requests":       n,
		"successes":      success.Load(),
		"concurrency":    concurrency,
		"elapsed_s":      elapsed,
		"throughput_rps": float64(n) / elapsed,
		"p95_ms":         lat[int(0.95*float64(n-1))],
		"p99_ms":         lat[int(0.99*float64(n-1))],
		"p50_ms":         lat[int(0.50*float64(n-1))],
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(summary)
	if success.Load() != int64(n) {
		os.Exit(1)
	}
}

func getenv(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
