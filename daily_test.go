package main

import (
	"bytes"
	"io"
	"sync"
	"testing"
	"time"
)

func TestDayKeyOf(t *testing.T) {
	d1 := time.Date(2026, 8, 16, 23, 59, 59, 0, time.Local)
	d2 := time.Date(2026, 8, 17, 0, 0, 0, 0, time.Local)
	d3 := time.Date(2026, 8, 17, 12, 0, 0, 0, time.Local)
	if dayKeyOf(d1) == dayKeyOf(d2) {
		t.Error("相邻两天应有不同 dayKey")
	}
	if dayKeyOf(d2) != dayKeyOf(d3) {
		t.Error("同一天应有相同 dayKey")
	}
	if dayKeyOf(d1)+1 != dayKeyOf(d2) {
		t.Error("dayKey 应连续递增")
	}
}

func TestNextDay(t *testing.T) {
	now := time.Date(2026, 8, 16, 22, 30, 0, 0, time.Local)
	w := nextDay(now)
	if w != 1*time.Hour+30*time.Minute+time.Second {
		t.Errorf("nextDay = %v, want 1h30m1s", w)
	}
	// 刚过 0 点
	now2 := time.Date(2026, 8, 16, 0, 0, 5, 0, time.Local)
	if w2 := nextDay(now2); w2 != 23*time.Hour+59*time.Minute+56*time.Second {
		t.Errorf("nextDay = %v, want 23h59m56s", w2)
	}
}

func TestLimiterGlobalShared(t *testing.T) {
	// 两个 reader 共享一个限速器：总速率受限于限速值（而非每连接）
	const rate = 50.0 // MB/s
	lim := newLimiter(rate * (1 << 20))

	size := int64(rate) * (1 << 20) * 2 // 2 秒的量
	half := size / 2
	r1 := &limitedReader{r: bytes.NewReader(make([]byte, half)), l: lim}
	r2 := &limitedReader{r: bytes.NewReader(make([]byte, size-half)), l: lim}

	start := time.Now()
	var wg sync.WaitGroup
	for _, r := range []io.Reader{r1, r2} {
		wg.Add(1)
		go func(rr io.Reader) {
			defer wg.Done()
			io.Copy(io.Discard, rr)
		}(r)
	}
	wg.Wait()
	elapsed := time.Since(start)

	actual := float64(size) / (1 << 20) / elapsed.Seconds()
	t.Logf("双连接共享限速: 目标 %.0f MB/s, 实际 %.1f MB/s", rate, actual)
	if actual > rate*1.2 || actual < rate*0.8 {
		t.Errorf("总速率 %.1f MB/s 超出容差（应为全局总限速而非每连接）", actual)
	}
}
