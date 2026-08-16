package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

// 常量
const (
	bufferSize       = 64 * 1024        // 拷贝缓冲区 64KB
	idleTimeout      = 60 * time.Second // 流式读取 60 秒无数据视为挂死
	requestTimeout   = 30 * time.Second // 建立连接/响应头超时
	allCooledWait    = 10 * time.Second // 所有源均冷却时的等待时间
	browserUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

// Downloader 下载执行器。
type Downloader struct {
	pool   *SourcePool
	stats  *Stats
	cfg    *Config
	client *http.Client
	logger *log.Logger
}

// NewDownloader 创建下载器。
func NewDownloader(pool *SourcePool, stats *Stats, cfg *Config, logger *log.Logger) *Downloader {
	transport := &http.Transport{
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: requestTimeout,
		DisableCompression:    true,
	}
	return &Downloader{
		pool:   pool,
		stats:  stats,
		cfg:    cfg,
		client: &http.Client{Transport: transport},
		logger: logger,
	}
}

// Worker 单并发下载循环：持续取源下载直到 ctx 取消。
func (d *Downloader) Worker(ctx context.Context, id int) {
	for {
		src := d.pool.Next()
		if src == nil {
			// 所有源均在冷却中，等待后重试
			select {
			case <-ctx.Done():
				return
			case <-time.After(allCooledWait):
				continue
			}
		}
		err := d.downloadOne(ctx, src)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			d.pool.ReportFailure(src, err)
			d.logger.Printf("[worker %d] %s 下载失败: %v", id, src.URL, err)
			continue
		}
		d.pool.ReportSuccess(src)
	}
}

// downloadOne 下载单个文件并丢弃数据，成功返回 nil。
func (d *Downloader) downloadOne(ctx context.Context, src *Source) error {
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, src.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", browserUserAgent)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Connection", "keep-alive")

	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096)) // 尽量排空连接以便复用
		return fmt.Errorf("HTTP 状态码 %d", resp.StatusCode)
	}

	// 数据读取链：限速 -> 空闲超时保护
	var r io.Reader = resp.Body
	if d.cfg.RateLimit > 0 {
		r = newRateLimiter(resp.Body, float64(d.cfg.RateLimit)*(1<<20))
	}
	guard := &idleGuard{r: r, timeout: idleTimeout, cancel: cancel}
	r = guard
	guard.startWatch()

	d.stats.IncActive()
	defer d.stats.DecActive()

	buf := make([]byte, bufferSize)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			d.stats.AddBytes(int64(n))
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil // 正常下载完成
			}
			if errors.Is(rerr, errIdleTimeout) {
				return fmt.Errorf("连接 %s 无数据，已断开: %w", idleTimeout, rerr)
			}
			return rerr
		}
	}
}

// errIdleTimeout 空闲超时错误。
var errIdleTimeout = errors.New("空闲超时")

// idleGuard 包装 Reader：若超过 timeout 无数据到达则调用 cancel 打断请求。
type idleGuard struct {
	r       io.Reader
	timeout time.Duration
	cancel  context.CancelFunc
	mu      sync.Mutex
	last    time.Time // 最近一次有数据到达的时间
	done    bool      // 已结束（EOF 或已触发超时）
	expired bool      // 是否已触发空闲超时
}

func (g *idleGuard) Read(p []byte) (int, error) {
	n, err := g.r.Read(p)
	if n > 0 {
		g.mu.Lock()
		g.last = time.Now()
		g.mu.Unlock()
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			g.mu.Lock()
			g.done = true
			g.mu.Unlock()
			return n, err
		}
		// 底层 Read 被打断：若为超时触发，转为明确的空闲超时错误
		g.mu.Lock()
		expired := g.expired
		g.mu.Unlock()
		if expired {
			return n, errIdleTimeout
		}
	}
	return n, err
}

// startWatch 启动空闲看护 goroutine，超时无数据则 cancel 打断底层 Read。
func (g *idleGuard) startWatch() {
	g.mu.Lock()
	g.last = time.Now()
	g.mu.Unlock()
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				g.mu.Lock()
				if g.done {
					g.mu.Unlock()
					return
				}
				dead := time.Since(g.last) > g.timeout
				if dead {
					g.expired = true
				}
				g.mu.Unlock()
				if dead {
					g.cancel() // 打断阻塞中的 Read
					return
				}
			}
		}
	}()
}

// rateLimiter 基于真实时间的令牌桶限速器：平均速率不超过 bytesPerSec。
// 允许小额（deficit=1MB）透支，透支超限后一次性休眠补齐差额，把频繁的微秒级
// sleep 合并为低频的毫秒级 sleep，规避操作系统 sleep 精度导致的速率损失；
// 每次休眠后以真实时间重新记账，长期平均速率保持精确。
type rateLimiter struct {
	r           io.Reader
	bytesPerSec float64
	burst       float64 // 额度上限（字节），防止长期休眠后的突发
	deficit     float64 // 允许透支额度（字节）
	mu          sync.Mutex
	allowance   float64 // 当前额度（可为负）
	last        time.Time
}

const rateJitter = 1 << 20 // 允许的速率抖动（突发/透支）1MB

// newRateLimiter 创建限速器。
func newRateLimiter(r io.Reader, bytesPerSec float64) *rateLimiter {
	return &rateLimiter{
		r:           r,
		bytesPerSec: bytesPerSec,
		burst:       rateJitter,
		deficit:     rateJitter,
		last:        time.Now(),
	}
}

func (rl *rateLimiter) Read(p []byte) (int, error) {
	n, err := rl.r.Read(p)
	if n > 0 {
		rl.wait(float64(n))
	}
	return n, err
}

// wait 结算本次读取 n 字节所需的时间额度，透支超限则批量休眠补齐。
func (rl *rateLimiter) wait(n float64) {
	rl.mu.Lock()
	now := time.Now()
	rl.allowance += now.Sub(rl.last).Seconds() * rl.bytesPerSec
	if rl.allowance > rl.burst {
		rl.allowance = rl.burst
	}
	rl.last = now
	rl.allowance -= n

	if rl.allowance >= -rl.deficit {
		rl.mu.Unlock()
		return // 未透支超限，无需休眠
	}
	need := -rl.allowance / rl.bytesPerSec // 从当前透支补齐到 0
	rl.allowance = 0
	rl.mu.Unlock()

	time.Sleep(time.Duration(need * float64(time.Second)))

	rl.mu.Lock()
	rl.last = time.Now() // 以真实睡眠时间为准，自校正精度误差
	rl.mu.Unlock()
}
