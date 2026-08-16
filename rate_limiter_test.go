package main

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"
)

func TestRateLimiterAccuracy(t *testing.T) {
	for _, rate := range []float64{10, 50, 100} {
		size := int64(rate) * (1 << 20) * 2 // 2 秒的量
		src := bytes.NewReader(make([]byte, size))
		lim := newLimiter(rate * (1 << 20))
		rl := &limitedReader{r: src, l: lim}
		start := time.Now()
		n, err := io.Copy(io.Discard, rl)
		elapsed := time.Since(start)
		actual := float64(n) / (1 << 20) / elapsed.Seconds()
		fmt.Printf("目标 %.0f MB/s: n=%d err=%v elapsed=%v 实际=%.1f MB/s\n", rate, n, err, elapsed.Round(time.Millisecond), actual)
		if actual > rate*1.2 || actual < rate*0.8 {
			t.Errorf("速率 %.1f 超出容差", actual)
		}
	}
}
