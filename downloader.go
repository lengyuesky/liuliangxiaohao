package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

// 常量
const (
	bufferSize        = 64 * 1024        // 拷贝缓冲区 64KB
	idleTimeout       = 60 * time.Second // 流式读取 60 秒无数据视为挂死
	requestTimeout    = 30 * time.Second // 建立连接/响应头超时
	connectTimeout    = 10 * time.Second // TCP 拨号超时（防坏源卡死 worker 30 秒）
	allCooledWait     = 10 * time.Second // 所有源均冷却时的等待时间
	slowCheckInterval = 15 * time.Second // 下载中滑动窗口速度检查间隔
	// 慢速阈值基准：单连接理论速度 = RATE_LIMIT/CONCURRENCY，实际低于其 halfShare 倍视为慢
	slowHalfShare    = 0.5
	slowBaseMBps     = 5.0 // RATE_LIMIT=0（不限速）时单连接低于 5MB/s 视为慢
	browserUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36"
)

// slowSpeedThreshold 固定基准阈值（字节/秒），源池默认慢速判定值；
// 实际阈值由 newSlowThreshold 按限速与并发动态计算后通过 SetSlowThreshold 设置。
const slowSpeedThreshold = slowBaseMBps * (1 << 20)

// errFileSlow 单文件下载过慢（源过慢）。
var errFileSlow = errors.New("下载过慢（源过慢）")

// httpStatusError HTTP 非 2xx 状态码错误，携带状态码供分类处理。
type httpStatusError struct{ code int }

func (e *httpStatusError) Error() string { return fmt.Sprintf("HTTP 状态码 %d", e.code) }

// permanentStatusCodes 确定性失败状态码：源永久不可用，重试结果不会改变，
// 触发长冷却（403/404/410/418 等），避免反复撞墙。
var permanentStatusCodes = map[int]bool{
	http.StatusForbidden:        true, // 403 镜像站/CDN UA 黑名单等
	http.StatusNotFound:         true, // 404 文件已下线
	http.StatusMethodNotAllowed: true, // 405
	http.StatusGone:             true, // 410
	http.StatusTeapot:           true, // 418 华为云等对可疑请求的响应
}

// newSlowThreshold 计算慢速判定阈值（字节/秒）：
// 限速时取"单连接理论分配带宽的一半"（低于它说明源本身带宽不足，而非限速所致）；
// 不限速时固定 5MB/s。
func newSlowThreshold(rateLimitMBps int, concurrency int) float64 {
	if rateLimitMBps <= 0 || concurrency <= 0 {
		return slowSpeedThreshold
	}
	perConn := float64(rateLimitMBps) * (1 << 20) / float64(concurrency)
	t := perConn * slowHalfShare
	if t > slowSpeedThreshold {
		return slowSpeedThreshold
	}
	if t < 256*(1<<10) {
		return 256 * (1 << 10) // 下限 256KB/s，避免极端配置下阈值过低失去意义
	}
	return t
}

// Downloader 下载执行器。
type Downloader struct {
	pool              *SourcePool
	stats             *Stats
	cfg               *Config
	client            *http.Client
	logger            *log.Logger
	limiter           *Limiter      // 全局共享限速器（RATE_LIMIT>0 时非 nil）
	slowThreshold     float64       // 慢速判定阈值（字节/秒），NewDownloader 按限速环境计算
	slowCheckInterval time.Duration // 滑动窗口慢速检查间隔（测试可注入）
}

// NewDownloader 创建下载器。
func NewDownloader(pool *SourcePool, stats *Stats, cfg *Config, logger *log.Logger) *Downloader {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   connectTimeout, // 坏源（不可达 IP）最多卡 10 秒即换源
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: requestTimeout,
		DisableCompression:    true,
	}
	var limiter *Limiter
	if cfg.RateLimit > 0 {
		limiter = newLimiter(float64(cfg.RateLimit) * (1 << 20))
	}
	threshold := newSlowThreshold(cfg.RateLimit, cfg.Concurrency)
	pool.SetSlowThreshold(threshold)
	return &Downloader{
		pool:              pool,
		stats:             stats,
		cfg:               cfg,
		client:            &http.Client{Transport: transport},
		logger:            logger,
		limiter:           limiter,
		slowThreshold:     threshold,
		slowCheckInterval: slowCheckInterval,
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
			// 确定性失败（403/404 等）：立即长冷却，不再反复重试
			var hse *httpStatusError
			if errors.As(err, &hse) && permanentStatusCodes[hse.code] {
				d.pool.ReportPermanentFailure(src, err)
				d.logger.Printf("[worker %d] %s 永久失败: %v，已冷却 %s", id, src.URL, err, permanentCool)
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
// 下载期间每 slowCheckInterval 检查一次滑动窗口速度：窗口平均速度低于阈值
// 即视为源过慢（返回 errFileSlow 换源）；速度达标则持续下载（大文件可长期占用）。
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
		return 0, &httpStatusError{code: resp.StatusCode}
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

	var total int64
	buf := make([]byte, bufferSize)
	winStart := time.Now() // 滑动窗口起点
	var winBytes int64     // 窗口内下载字节
	for {
		// 滑动窗口慢速检查：窗口内平均速度低于阈值 -> 源过慢换源
		if time.Since(winStart) >= d.slowCheckInterval {
			elapsed := time.Since(winStart).Seconds()
			if elapsed > 0 && float64(winBytes)/elapsed < d.slowThreshold {
				return total, errFileSlow
			}
			winStart = time.Now()
			winBytes = 0
		}
		n, rerr := r.Read(buf)
		if n > 0 {
			total += int64(n)
			winBytes += int64(n)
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
