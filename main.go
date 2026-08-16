package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata" // 内嵌时区数据库，容器内 TZ 环境变量生效，无需系统 tzdata 包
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

	log.Printf("宽带下行流量消耗器启动 | 并发=%d 源数量=%d 限速=%dMB/s 配额=%dGB 时长=%s 调度=%s",
		cfg.Concurrency, len(urls), cfg.RateLimit, cfg.TrafficLimit, cfg.Duration, scheduleStr(cfg.Schedule))
	for i, u := range urls {
		log.Printf("  源[%d] %s", i+1, u)
	}

	stats := newStats()
	pool := newSourcePool(urls, cfg.MaxFailures, cfg.CoolDown)
	dl := NewDownloader(pool, stats, cfg, log.Default())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 主循环：等待窗口 -> 运行会话 -> 检查退出条件
	for {
		// 1) 等待调度窗口开始
		if cfg.Schedule != nil {
			if wait := cfg.Schedule.NextStart(time.Now()); wait > 0 {
				log.Printf("当前在调度窗口外（窗口 %s），%s 后开始消耗流量", cfg.Schedule, wait.Round(time.Second))
				select {
				case <-ctx.Done():
					log.Printf("收到退出信号，程序结束")
					return
				case <-time.After(wait):
				}
			}
		}

		// 2) 运行一个会话，返回是否应整体退出
		quit := runSession(ctx, cfg, stats, pool, dl)
		if quit {
			break
		}
		log.Printf("调度窗口结束，等待下一窗口")
	}

	printSummary(cfg, stats, pool)
}

// runSession 运行一轮下载会话，直到窗口结束/配额达成/时长耗尽/收到信号。
// 返回 true 表示整个程序应退出。
func runSession(ctx context.Context, cfg *Config, stats *Stats, pool *SourcePool, dl *Downloader) bool {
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

	for {
		select {
		case <-ctx.Done():
			log.Printf("收到退出信号，正在停止下载...")
			cancel()
			wg.Wait()
			stats.AddRun(time.Since(sessionStart))
			return true

		case <-ticker.C:
			// 配额达成
			if cfg.TrafficLimit > 0 && stats.TotalBytes() >= cfg.TrafficLimit*(1<<30) {
				log.Printf("已达成流量配额 %dGB，停止下载", cfg.TrafficLimit)
				cancel()
				wg.Wait()
				stats.AddRun(time.Since(sessionStart))
				return true
			}
			// 时长耗尽（含此前各会话累计）
			if cfg.Duration > 0 && stats.RunTotal()+time.Since(sessionStart) >= cfg.Duration {
				log.Printf("已达运行时长 %s，停止下载", cfg.Duration)
				cancel()
				wg.Wait()
				stats.AddRun(time.Since(sessionStart))
				return true
			}
			// 调度窗口结束
			if cfg.Schedule != nil && !cfg.Schedule.Contains(time.Now()) {
				log.Printf("调度窗口结束，暂停下载")
				cancel()
				wg.Wait()
				stats.AddRun(time.Since(sessionStart))
				return false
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
			totalGB, speed := stats.Snapshot()
			run := stats.RunTotal() + time.Since(sessionStart)
			log.Printf("[统计] 本次运行 %s | 累计 %.2f GB | 当前速度 %.1f MB/s | 活跃连接 %d/%d",
				run.Round(time.Second), totalGB, speed, stats.Active(), cfg.Concurrency)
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

// scheduleStr 调度窗口的显示字符串。
func scheduleStr(w *Window) string {
	if w == nil {
		return "一直运行"
	}
	return w.String()
}
