package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 程序全部配置，来自环境变量（均有默认值）。
type Config struct {
	Concurrency    int           // 并发下载 goroutine 数
	DailyLimit     int64         // 每日流量配额（GB，按本地自然日 0 点重置），0 表示不限
	Duration       time.Duration // 总运行时长（调试用），0 表示长期运行
	RateLimit      int           // 全局总限速（MB/s，所有连接共享），0 表示不限
	Schedule       *Window       // 每日固定窗口（可选），nil 表示无窗口（配额驱动）
	RandomStartMax int           // 每日随机启动延迟上限（分钟），配额重置后随机等待 0~N 分钟再开始；0 表示不延迟
	URLsFile       string        // 自定义 URL 列表文件路径，空表示使用内置列表
	MaxFailures    int           // 单源连续失败达到该次数后冷却
	CoolDown       time.Duration // 源冷却时长
	LogInterval    time.Duration // 统计日志输出间隔
}

// Window 每日运行窗口（本地时区），支持跨天，如 23:00-02:00。
// Start/End 为当天 0 点起的秒数。
type Window struct {
	Start, End int
}

// Contains 判断时间 t 是否在窗口内。
func (w *Window) Contains(t time.Time) bool {
	sec := t.Hour()*3600 + t.Minute()*60 + t.Second()
	if w.Start <= w.End {
		return sec >= w.Start && sec < w.End
	}
	// 跨天窗口（如 23:00-02:00）
	return sec >= w.Start || sec < w.End
}

// NextStart 返回从时间 t 起，距离下一个窗口开始还需等待多久（窗口内返回 0）。
func (w *Window) NextStart(t time.Time) time.Duration {
	sec := t.Hour()*3600 + t.Minute()*60 + t.Second()
	day := 24 * time.Hour
	if w.Start <= w.End {
		switch {
		case sec < w.Start:
			return time.Duration(w.Start-sec) * time.Second
		case sec >= w.End:
			return day - time.Duration(sec-w.Start)*time.Second
		default:
			return 0 // 窗口内
		}
	}
	// 跨天窗口
	switch {
	case sec >= w.Start:
		return day - time.Duration(sec-w.Start)*time.Second
	case sec >= w.End:
		return time.Duration(w.Start-sec) * time.Second
	default:
		return 0 // 窗口内
	}
}

// String 输出窗口的易读形式。
func (w *Window) String() string {
	return fmt.Sprintf("%02d:%02d-%02d:%02d", w.Start/3600, w.Start%3600/60, w.End/3600, w.End%3600/60)
}

// loadConfig 从环境变量加载配置，非法值直接报错退出。
func loadConfig() (*Config, error) {
	cfg := &Config{
		Concurrency:    1,   // 默认并发 1（配合 10MB/s 限速足够）
		DailyLimit:     100, // 默认每日配额 100GB
		Duration:       0,
		RateLimit:      10,  // 默认全局总限速 10MB/s
		RandomStartMax: 180, // 默认每日随机启动延迟 0-3 小时
		URLsFile:       "",
		MaxFailures:    5,
		CoolDown:       60 * time.Second,
		LogInterval:    10 * time.Second,
	}

	var err error
	if cfg.Concurrency, err = envInt("CONCURRENCY", cfg.Concurrency); err != nil {
		return nil, err
	}
	limitGB, err := envInt("DAILY_LIMIT_GB", int(cfg.DailyLimit))
	if err != nil {
		return nil, err
	}
	cfg.DailyLimit = int64(limitGB)
	if cfg.RateLimit, err = envInt("RATE_LIMIT", cfg.RateLimit); err != nil {
		return nil, err
	}
	if cfg.RandomStartMax, err = envInt("RANDOM_START_MAX", cfg.RandomStartMax); err != nil {
		return nil, err
	}
	if cfg.MaxFailures, err = envInt("MAX_FAILURES", cfg.MaxFailures); err != nil {
		return nil, err
	}

	if v := os.Getenv("DURATION"); v != "" {
		if cfg.Duration, err = parseDuration(v); err != nil {
			return nil, fmt.Errorf("DURATION 非法: %w", err)
		}
	}
	if v := os.Getenv("LOG_INTERVAL"); v != "" {
		if cfg.LogInterval, err = parseDuration(v); err != nil {
			return nil, fmt.Errorf("LOG_INTERVAL 非法: %w", err)
		}
	}
	if v := os.Getenv("COOLDOWN"); v != "" {
		if cfg.CoolDown, err = parseDuration(v); err != nil {
			return nil, fmt.Errorf("COOLDOWN 非法: %w", err)
		}
	}

	if v := os.Getenv("SCHEDULE"); v != "" {
		w, err := parseWindow(v)
		if err != nil {
			return nil, err
		}
		cfg.Schedule = w
	}

	cfg.URLsFile = os.Getenv("URLS_FILE")

	// 参数合法性校验
	if cfg.Concurrency < 1 || cfg.Concurrency > 256 {
		return nil, fmt.Errorf("CONCURRENCY 必须在 1-256 之间，当前 %d", cfg.Concurrency)
	}
	if cfg.DailyLimit < 0 || cfg.RateLimit < 0 || cfg.RandomStartMax < 0 || cfg.MaxFailures < 1 {
		return nil, fmt.Errorf("DAILY_LIMIT_GB / RATE_LIMIT / RANDOM_START_MAX 不能为负，MAX_FAILURES 必须 >= 1")
	}
	return cfg, nil
}

// parseDuration 解析时长，支持秒(30)、分钟(5m)、小时(2h)、组合(1h30m)。
func parseDuration(v string) (time.Duration, error) {
	if v == "" {
		return 0, nil
	}
	if n, err := strconv.Atoi(v); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	return time.ParseDuration(v)
}

// parseWindow 解析 "HH:MM-HH:MM" 形式的每日窗口。
func parseWindow(v string) (*Window, error) {
	parts := strings.Split(v, "-")
	if len(parts) != 2 {
		return nil, fmt.Errorf("SCHEDULE 格式应为 HH:MM-HH:MM，当前: %q", v)
	}
	parseHM := func(s string) (int, error) {
		hm := strings.Split(s, ":")
		if len(hm) != 2 || len(hm[0]) != 2 || len(hm[1]) != 2 {
			return 0, fmt.Errorf("时间格式应为 HH:MM: %q", s)
		}
		h, err1 := strconv.Atoi(hm[0])
		m, err2 := strconv.Atoi(hm[1])
		if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
			return 0, fmt.Errorf("时间超出范围: %q", s)
		}
		return h*3600 + m*60, nil
	}
	start, err := parseHM(strings.TrimSpace(parts[0]))
	if err != nil {
		return nil, err
	}
	end, err := parseHM(strings.TrimSpace(parts[1]))
	if err != nil {
		return nil, err
	}
	if start == end {
		return nil, fmt.Errorf("SCHEDULE 起止时间不能相同: %q", v)
	}
	return &Window{Start: start, End: end}, nil
}

// envInt 读取整数环境变量，空值返回默认值。
func envInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("环境变量 %s 非法（应为整数）: %q", key, v)
	}
	return n, nil
}
