package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata" // 内嵌时区数据库，容器内 TZ 环境变量生效，无需系统 tzdata 包
)

// stopReason 一次下载会话的停止原因。
type stopReason int

const (
	stopQuit       stopReason = iota // 收到信号或 DURATION 耗尽：整个程序退出
	stopDailyLimit                   // 今日配额已用完：等待次日 0 点后随机时刻恢复
)

func main() {
	log.SetFlags(log.LstdFlags)

	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("配置错误: %v", err)
	}

	urls, err := loadURLs(cfg.URLsFile)
	if err != nil {
		log.Fatalf("加载 URL 列表失败: %v", err)
	}

	log.Printf("宽带下行流量消耗器启动（长期运行）| 并发=%d 源数量=%d 总限速=%dMB/s 每日配额=%dGB 随机开始=0点后%d分钟内 时长=%s",
		cfg.Concurrency, len(urls), cfg.RateLimit, cfg.DailyLimit, cfg.RandomStartMax, cfg.Duration)
	for i, u := range urls {
		log.Printf("  源[%d] %s", i+1, u)
	}

	stats := newStats()
	pool := newSourcePool(urls, cfg.MaxFailures, cfg.CoolDown)
	dl := NewDownloader(pool, stats, cfg, log.Default())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	wallStart := time.Now() // 墙钟起点：DURATION 按此计算（含等待，保证可退出）

	// 主循环（配额驱动，无窗口）：
	// 1. 启动/容器重启后立即下载当日剩余配额（不等待随机时刻）
	// 2. 当日配额用完 -> 等到次日 0 点 -> 等待当天随机开始时刻 -> 继续下载
	for {
		// 1) 今日配额已用完：等到次日 0 点，再等待当天随机开始时刻
		if cfg.DailyLimit > 0 && stats.DayBytes() >= cfg.DailyLimit*(1<<30) {
			log.Printf("今日配额 %dGB 已用完，%s 后自动恢复", cfg.DailyLimit, nextDay(time.Now()).Round(time.Second))
			if !waitUntil(ctx, time.Now().Add(nextDay(time.Now())), wallStart, cfg, stats) {
				printSummary(cfg, stats, pool)
				return
			}
			// 新的一天：等待当天随机开始时刻（本地 0 点起 0~N 分钟随机）
			mins := randomStartMinutes(cfg.RandomStartMax)
			if mins > 0 {
				now := time.Now()
				midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
				target := midnight.Add(time.Duration(mins) * time.Minute)
				log.Printf("今日随机开始时刻 %s，%s 后开始下载", startTimeString(mins), time.Until(target).Round(time.Second))
				if !waitUntil(ctx, target, wallStart, cfg, stats) {
					printSummary(cfg, stats, pool)
					return
				}
			}
			continue
		}

		// 2) 运行一个会话
		reason := runSession(ctx, cfg, stats, pool, dl, wallStart)
		switch reason {
		case stopQuit:
			printSummary(cfg, stats, pool)
			return

		case stopDailyLimit:
			// 回到循环顶部：等待次日 0 点 + 当天随机开始时刻
		}
	}
}

// idleLogInterval 空闲等待期间的心跳日志间隔（1 小时一次，避免刷屏）。
const idleLogInterval = time.Hour

// waitUntil 阻塞等待到 target 时刻，期间响应退出信号与 DURATION（墙钟），
// 并每 idleLogInterval 输出一次空闲心跳日志。
// 返回 false 表示应退出程序。
func waitUntil(ctx context.Context, target, wallStart time.Time, cfg *Config, stats *Stats) bool {
	lastLog := time.Now()
	for {
		remaining := time.Until(target)
		if remaining <= 0 {
			return true
		}
		if cfg.Duration > 0 {
			if wallLeft := cfg.Duration - time.Since(wallStart); wallLeft < remaining {
				remaining = wallLeft // 提前醒来检查时长
			}
		}
		// 空闲心跳：每 1 小时输出一次当前状态
		if time.Since(lastLog) >= idleLogInterval {
			lastLog = time.Now()
			quotaStr := "不限"
			if cfg.DailyLimit > 0 {
				quotaStr = strconv.FormatInt(cfg.DailyLimit, 10)
			}
			log.Printf("[空闲] 今日 %.2f/%s GB | 预计 %s 后恢复下载",
				float64(stats.DayBytes())/(1<<30), quotaStr, time.Until(target).Round(time.Second))
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(remaining):
			if cfg.Duration > 0 && time.Since(wallStart) >= cfg.Duration {
				return false
			}
		}
	}
}

// nextDay 返回从 t 起到明天 00:00:01 的时长（1 秒缓冲避免 0 点边界竞态）。
func nextDay(t time.Time) time.Duration {
	midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 1, 0, t.Location()).Add(24 * time.Hour)
	return midnight.Sub(t)
}

// runSession 运行一轮下载会话，直到每日配额用完/时长耗尽/收到信号。
func runSession(ctx context.Context, cfg *Config, stats *Stats, pool *SourcePool, dl *Downloader, wallStart time.Time) stopReason {
	sessionStart := time.Now()

	// 启动统计日志
	logDone := make(chan struct{})
	go statsLogger(cfg, stats, pool, sessionStart, logDone)
	defer close(logDone)

	// 启动并发下载 worker
	wg := &sync.WaitGroup{}
	dlCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := 0; i < cfg.Concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dl.Worker(dlCtx, id)
		}(i)
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	// 会话停止后统一收尾
	finish := func() {
		cancel()
		wg.Wait()
		stats.AddRun(time.Since(sessionStart))
	}

	for {
		select {
		case <-ctx.Done():
			log.Printf("收到退出信号，正在停止下载...")
			finish()
			return stopQuit

		case <-ticker.C:
			// 今日配额已用完（按本地自然日，0 点自动重置）
			if cfg.DailyLimit > 0 && stats.DayBytes() >= cfg.DailyLimit*(1<<30) {
				log.Printf("今日配额 %dGB 已用完，暂停下载", cfg.DailyLimit)
				finish()
				return stopDailyLimit
			}
			// 时长耗尽（墙钟，含等待；调试用，长期运行不设置）
			if cfg.Duration > 0 && time.Since(wallStart) >= cfg.Duration {
				log.Printf("已达运行时长 %s，停止下载", cfg.Duration)
				finish()
				return stopQuit
			}
		}
	}
}

// statsLogger 周期性输出运行统计到 stdout（供 docker logs 查看）。
func statsLogger(cfg *Config, stats *Stats, pool *SourcePool, sessionStart time.Time, done chan struct{}) {
	ticker := time.NewTicker(cfg.LogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			_, speed := stats.Snapshot()
			run := stats.RunTotal() + time.Since(sessionStart)
			quotaStr := "不限"
			if cfg.DailyLimit > 0 {
				quotaStr = strconv.FormatInt(cfg.DailyLimit, 10)
			}
			log.Printf("[统计] 今日 %.2f/%s GB | 本次运行 %s | 当前速度 %.1f MB/s | 活跃连接 %d/%d",
				float64(stats.DayBytes())/(1<<30), quotaStr, run.Round(time.Second), speed, stats.Active(), cfg.Concurrency)
		}
	}
}

// printSummary 输出最终统计汇总。
func printSummary(cfg *Config, stats *Stats, pool *SourcePool) {
	totalGB, _ := stats.Snapshot()
	runTotal := stats.RunTotal()
	avgMBps := float64(0)
	if sec := runTotal.Seconds(); sec > 0 {
		avgMBps = float64(stats.TotalBytes()) / (1 << 20) / sec
	}
	log.Printf("==== 最终统计 ====")
	log.Printf("总运行时长: %s | 累计流量: %.2f GB | 平均速度: %.1f MB/s",
		runTotal.Round(time.Second), totalGB, avgMBps)
	for i, st := range pool.Status() {
		state := "正常"
		if st.Cooling {
			state = "冷却中"
		}
		extra := ""
		if st.LastErr != "" {
			extra = " | 最近错误: " + st.LastErr
		}
		log.Printf("  源[%d] 成功=%d 失败=%d 状态=%s%s", i+1, st.OK, st.Fail, state, extra)
	}
	log.Printf("==== 结束 ====")
}
