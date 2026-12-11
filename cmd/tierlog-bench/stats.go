package main

import (
	"encoding/json"
	"math"
	"os"
	"sort"
)

// Percentiles summarizes a latency sample in milliseconds.
type Percentiles struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	P999  float64 `json:"p999_ms"`
	Max   float64 `json:"max_ms"`
}

// summarize takes latencies in microseconds and sorts them in place.
func summarize(us []int64) Percentiles {
	if len(us) == 0 {
		return Percentiles{}
	}
	sort.Slice(us, func(i, j int) bool { return us[i] < us[j] })
	var sum float64
	for _, v := range us {
		sum += float64(v)
	}
	ms := func(v int64) float64 { return math.Round(float64(v)/10) / 100 } // µs -> ms, 2 decimals
	q := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(us)))) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(us) {
			i = len(us) - 1
		}
		return ms(us[i])
	}
	return Percentiles{
		Count: len(us),
		Mean:  math.Round(sum/float64(len(us))/10) / 100,
		P50:   q(0.50),
		P95:   q(0.95),
		P99:   q(0.99),
		P999:  q(0.999),
		Max:   ms(us[len(us)-1]),
	}
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
