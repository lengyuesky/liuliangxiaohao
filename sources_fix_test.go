package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestNewSlowThreshold 验证动态慢速阈值：
// 限速时取单连接分配带宽的一半；不限速固定 5MB/s；有下限保护。
func TestNewSlowThreshold(t *testing.T) {
	cases := []struct {
		rateMBps int
		conc     int
		wantMBps float64
	}{
		{0, 4, slowBaseMBps},   // 不限速 -> 5MB/s
		{10, 4, 1.25},          // 10/4*0.5
		{50, 8, 3.125},         // 50/8*0.5 = 3.125
		{10, 1, 5},             // 单连接独占限速 -> 封顶 5MB/s
		{100, 1, 5},            // 高于基准 -> 封顶 5MB/s
		{1, 256, 256.0 / 1024}, // 极端低分配 -> 下限 256KB/s
	}
	for _, c := range cases {
		got := newSlowThreshold(c.rateMBps, c.conc) / (1 << 20)
		if got != c.wantMBps {
			t.Errorf("newSlowThreshold(%d, %d) = %.4f MB/s, want %.4f", c.rateMBps, c.conc, got, c.wantMBps)
		}
	}
}

// TestHTTPStatusError 验证 downloadOne 对非 2xx 返回携带状态码的错误类型。
func TestHTTPStatusError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	_, _, pool, dl := newTestEnv(t, []string{srv.URL})
	src := pool.Next()
	_, err := dl.downloadOne(context.Background(), src)
	if err == nil {
		t.Fatal("403 应当报错")
	}
	var hse *httpStatusError
	if !errors.As(err, &hse) {
		t.Fatalf("错误类型应为 *httpStatusError, got %T: %v", err, err)
	}
	if hse.code != http.StatusForbidden {
		t.Errorf("状态码 = %d, want 403", hse.code)
	}
}

// TestPermanentFailureCooldown 验证永久失败（403/404 等）立即长冷却，不再反复重试。
func TestPermanentFailureCooldown(t *testing.T) {
	pool := newSourcePool([]string{"http://a/1"}, 3, time.Second)
	src := pool.Next()

	// 永久失败一次即冷却
	pool.ReportPermanentFailure(src, &httpStatusError{code: http.StatusForbidden})
	if pool.Next() != nil {
		t.Fatal("永久失败后源应立即进入冷却")
	}
	// 冷却时长应为 permanentCool（30 分钟）
	statuses := pool.Status()
	if len(statuses) != 1 || !statuses[0].Cooling {
		t.Fatal("源应处于冷却状态")
	}
	if got := time.Until(src.cooledTill); got < permanentCool-5*time.Second || got > permanentCool {
		t.Errorf("冷却时长 = %v, want 约 %v", got, permanentCool)
	}
	// 失败计数应累计（供汇总日志）
	if pool.sources[0].failCount != 1 {
		t.Errorf("failCount = %d, want 1", pool.sources[0].failCount)
	}
}

// TestSlowSourceSlidingWindow 验证下载中滑动窗口慢速检测：慢源在窗口期内被换源。
func TestSlowSourceSlidingWindow(t *testing.T) {
	// 服务器以 ~200KB/s 慢速发数据
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "104857600") // 声明 100MB
		chunk := make([]byte, 64*1024)
		for {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			time.Sleep(300 * time.Millisecond) // 64KB/300ms ≈ 213KB/s
		}
	}))
	defer srv.Close()

	_, _, pool, dl := newTestEnv(t, []string{srv.URL})
	src := pool.Next()
	dl.slowThreshold = 1 * (1 << 20)              // 1MB/s 阈值
	dl.slowCheckInterval = 300 * time.Millisecond // 300ms 窗口

	start := time.Now()
	n, err := dl.downloadOne(context.Background(), src)
	elapsed := time.Since(start)

	if !errors.Is(err, errFileSlow) {
		t.Fatalf("慢源应返回 errFileSlow, got %v", err)
	}
	if n == 0 {
		t.Error("慢速判定前应已下载部分数据")
	}
	if elapsed > 3*time.Second {
		t.Errorf("慢源应在 1-2 个窗口内被换源, 实际耗时 %v", elapsed)
	}
}

// TestFastSourceNotSlow 验证快速源在相同窗口参数下不会被误判。
func TestFastSourceNotSlow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(make([]byte, 8*1024*1024)) // 8MB 一次性写完
	}))
	defer srv.Close()

	_, _, pool, dl := newTestEnv(t, []string{srv.URL})
	src := pool.Next()
	dl.slowThreshold = 1 * (1 << 20)
	dl.slowCheckInterval = 300 * time.Millisecond

	_, err := dl.downloadOne(context.Background(), src)
	if err != nil {
		t.Fatalf("快速源不应被判定为慢: %v", err)
	}
}
