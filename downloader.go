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
	maxFileDuration  = 5 * time.Minute  // 单文件最大下载时长，超时换源（防慢源占坑）
	browserUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

// errFileSlow 单文件下载超时（源过慢）。
var errFileSlow = errors.New("下载超时（源过慢）")

// Downloader 下载执行器。
type Downloader struct {
	pool    *SourcePool
	stats   *Stats
	cfg     *Config
	client  *http.Client
	logger  *log.Logger
	limiter *Limiter // 全局共享限速器（RATE_LIMIT>0 时非 nil）
}

// NewDownloader 创建下载器。
func NewDownloader(pool *SourcePool, stats *Stats, cfg *Config, logger *log.Logger) *Downloader {
	transport := &http.Transport{
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: requestTimeout,
		DisableCompression:    true,
	}
	var limiter *Limiter
	if cfg.RateLimit > 0 {
		limiter = newLimiter(float64(cfg.RateLimit) * (1 << 20))
	}
	return &Downloader{
		pool:    pool,
		stats:   stats,
		cfg:     cfg,
		client:  &http.Client{Transport: transport},
		logger:  logger,
		limiter: limiter,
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
		start := time.Now()
		n, err := d.downloadOne(ctx, src)
		elapsed := time.Since(start)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, errFileSlow) {
				// 源过慢：不计失败，但记录速度（连续慢会触发冷却换源）
				d.pool.ReportSpeed(src, n, elapsed)
				d.logger.Printf("[worker %d] %s 下载过慢（%.1f MB/s），已换源", id, src.URL, speedMBps(n, elapsed))
				continue
			}
			d.pool.ReportFailure(src, err)
			d.logger.Printf("[worker %d] %s 下载失败: %v", id, src.URL, err)
			continue
		}
		d.pool.ReportSuccess(src)
		d.pool.ReportSpeed(src, n, elapsed)
	}
}

// speedMBps 计算下载速度（MB/s）。
func speedMBps(bytes int64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(bytes) / (1 << 20) / elapsed.Seconds()
}

// downloadOne 下载单个文件并丢弃数据，返回已下载字节数；成功返回 nil 错误。
func (d *Downloader) downloadOne(ctx context.Context, src *Source) (int64, error) {
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, src.URL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", browserUserAgent)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Connection", "keep-alive")

	resp, err := d.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096)) // 尽量排空连接以便复用
		return 0, fmt.Errorf("HTTP 状态码 %d", resp.StatusCode)
	}

	// 数据读取链：全局限速 -> 空闲超时保护
	var r io.Reader = resp.Body
	if d.limiter != nil {
		r = &limitedReader{r: resp.Body, l: d.limiter}
	}
	guard := &idleGuard{r: r, timeout: idleTimeout, cancel: cancel}
	r = guard
	guard.startWatch()

	d.stats.IncActive()
	defer d.stats.DecActive()

	dataStart := time.Now()
	var total int64
	buf := make([]byte, bufferSize)
	for {
		// 单文件最大下载时长：超时视为源过慢，返回已下载量并换源
		if time.Since(dataStart) > maxFileDuration {
			return total, errFileSlow
		}
		n, rerr := r.Read(buf)
		if n > 0 {
			total += int64(n)
			d.stats.AddBytes(int64(n))
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return total, nil // 正常下载完成
			}
			if errors.Is(rerr, errIdleTimeout) {
				return total, fmt.Errorf("连接 %s 无数据，已断开: %w", idleTimeout, rerr)
			}
			return total, rerr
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

// Limiter 全局共享令牌桶限速器：所有下载连接的总速率不超过 bytesPerSec。
// 允许小额（deficit=1MB）透支，透支超限后一次性休眠补齐差额，把频繁的微秒级
// sleep 合并为低频的毫秒级 sleep，规避操作系统 sleep 精度导致的速率损失；
// 每次休眠后以真实时间重新记账，长期平均速率保持精确。
type Limiter struct {
	bytesPerSec float64
	burst       float64 // 额度上限（字节），防止长期休眠后的突发
	deficit     float64 // 允许透支额度（字节）
	mu          sync.Mutex
	allowance   float64 // 当前额度（可为负）
	last        time.Time
}

const rateJitter = 1 << 20 // 允许的速率抖动（突发/透支）1MB

// newLimiter 创建全局限速器。
func newLimiter(bytesPerSec float64) *Limiter {
	return &Limiter{
		bytesPerSec: bytesPerSec,
		burst:       rateJitter,
		deficit:     rateJitter,
		last:        time.Now(),
	}
}

// Wait 结算读取 n 字节所需的时间额度，透支超限则批量休眠补齐。
// 休眠期间持有锁：防止其他调用方把本次休眠时间重复计入额度
// （若锁内结算 + 锁外休眠，并发调用时总速率会放大数倍）。
func (l *Limiter) Wait(n float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.allowance += now.Sub(l.last).Seconds() * l.bytesPerSec
	if l.allowance > l.burst {
		l.allowance = l.burst
	}
	l.last = now
	l.allowance -= n

	if l.allowance >= -l.deficit {
		return // 未透支超限，无需休眠
	}
	need := -l.allowance / l.bytesPerSec // 从当前透支补齐到 0
	l.allowance = 0
	time.Sleep(time.Duration(need * float64(time.Second)))
	l.last = time.Now() // 以真实睡眠时间为准，自校正精度误差
}

// limitedReader 包装单个连接的读取，读后向全局限速器结算。
type limitedReader struct {
	r io.Reader
	l *Limiter
}

func (lr *limitedReader) Read(p []byte) (int, error) {
	n, err := lr.r.Read(p)
	if n > 0 {
		lr.l.Wait(float64(n))
	}
	return n, err
}
