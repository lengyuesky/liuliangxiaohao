package main

import (
	"context"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// newTestEnv 创建测试用的配置、统计与下载器。
func newTestEnv(t *testing.T, urls []string) (*Config, *Stats, *SourcePool, *Downloader) {
	t.Helper()
	cfg := &Config{
		Concurrency: 2,
		DailyLimit:  0,
		Duration:    0,
		RateLimit:   0,
		MaxFailures: 3,
		CoolDown:    time.Second,
		LogInterval: time.Second,
	}
	stats := newStats()
	pool := newSourcePool(urls, cfg.MaxFailures, cfg.CoolDown)
	logger := log.New(os.Stderr, "", 0)
	return cfg, stats, pool, NewDownloader(pool, stats, cfg, logger)
}

func TestDownloadOneSuccess(t *testing.T) {
	const size = 8 * 1024 * 1024 // 8MB
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "8388608")
		// 写入 size 字节随机数据
		buf := make([]byte, 64*1024)
		for i := range buf {
			buf[i] = byte(i % 251)
		}
		remaining := size
		for remaining > 0 {
			n := len(buf)
			if remaining < n {
				n = remaining
			}
			w.Write(buf[:n])
			remaining -= n
		}
	}))
	defer srv.Close()

	_, stats, pool, dl := newTestEnv(t, []string{srv.URL})
	ctx := context.Background()

	src := pool.Next()
	if _, err := dl.downloadOne(ctx, src); err != nil {
		t.Fatalf("downloadOne 失败: %v", err)
	}
	if got := stats.TotalBytes(); got != size {
		t.Errorf("累计字节 = %d, want %d", got, size)
	}
}

func TestDownloadOneHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()

	_, stats, pool, dl := newTestEnv(t, []string{srv.URL})
	src := pool.Next()
	if _, err := dl.downloadOne(context.Background(), src); err == nil {
		t.Fatal("404 应当报错")
	}
	if stats.TotalBytes() != 0 {
		t.Errorf("404 不应累计流量: %d", stats.TotalBytes())
	}
}

func TestDownloadOneMidStreamCut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 声明 16MB 但只发 1MB 后中断连接
		w.Header().Set("Content-Length", "16777216")
		w.Write(make([]byte, 1024*1024))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, _, _ := hj.Hijack()
		conn.Close()
	}))
	defer srv.Close()

	_, stats, pool, dl := newTestEnv(t, []string{srv.URL})
	src := pool.Next()
	if _, err := dl.downloadOne(context.Background(), src); err == nil {
		t.Fatal("中断的连接应当报错")
	}
	if stats.TotalBytes() == 0 {
		t.Error("中断前已接收的数据应计入统计")
	}
}

func TestWorkerWithDeadSource(t *testing.T) {
	// 一个死源（连接即断）+ 一个活源：worker 应能从死源切换到活源
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, _ := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		conn.Close()
	}))
	defer dead.Close()

	alive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(make([]byte, 1024*1024)) // 1MB
	}))
	defer alive.Close()

	_, stats, _, dl := newTestEnv(t, []string{dead.URL, alive.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	dl.Worker(ctx, 1)

	if stats.TotalBytes() == 0 {
		t.Fatal("worker 应切换到活源产生流量")
	}
}
