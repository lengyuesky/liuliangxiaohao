package main

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config 程序全部配置，来自环境变量（均有默认值）。
type Config struct {
	Concurrency    int           // 并发下载 goroutine 数
	DailyLimit     int64         // 每日流量配额（GB，按本地自然日 0 点重置），0 表示不限
	Duration       time.Duration // 总运行时长（调试用），0 表示长期运行
	RateLimit      int           // 全局总限速（MB/s，所有连接共享），0 表示不限
	RandomStartMax int           // 每日随机开始时刻上限（分钟，从 0 点起）；默认 1440 = 当天任意时间随机；0 = 0 点开始
	URLsFile       string        // 自定义 URL 列表文件路径，空表示使用内置列表
	MaxFailures    int           // 单源连续失败达到该次数后冷却
	CoolDown       time.Duration // 源冷却时长
	LogInterval    time.Duration // 统计日志输出间隔
}

// loadConfig 从环境变量加载配置，非法值直接报错退出。
func loadConfig() (*Config, error) {
	cfg := &Config{
		Concurrency:    1,   // 默认并发 1（配合 10MB/s 限速足够）
		DailyLimit:     100, // 默认每日配额 100GB
		Duration:       0,
		RateLimit:      10,   // 默认全局总限速 10MB/s
		RandomStartMax: 1440, // 默认当天任意时间随机开始（0-24 小时）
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
