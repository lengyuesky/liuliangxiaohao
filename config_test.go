package main

import (
	"os"
	"testing"
	"time"
)

func TestLoadConfigDefaults(t *testing.T) {
	// 清空相关环境变量
	for _, k := range []string{"CONCURRENCY", "DAILY_LIMIT_GB", "DURATION", "RATE_LIMIT",
		"RANDOM_START_MAX", "URLS_FILE", "MAX_FAILURES", "LOG_INTERVAL", "COOLDOWN"} {
		os.Unsetenv(k)
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	// 默认：并发 1、每日配额 100GB、总限速 10MB/s、当天任意时间随机开始
	if cfg.Concurrency != 1 || cfg.DailyLimit != 100 || cfg.Duration != 0 ||
		cfg.RateLimit != 10 || cfg.RandomStartMax != 1440 || cfg.MaxFailures != 5 {
		t.Errorf("默认配置不符: %+v", cfg)
	}
}

func TestLoadConfigEnv(t *testing.T) {
	t.Setenv("CONCURRENCY", "8")
	t.Setenv("DAILY_LIMIT_GB", "100")
	t.Setenv("DURATION", "2h")
	t.Setenv("RATE_LIMIT", "50")
	t.Setenv("RANDOM_START_MAX", "720")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Concurrency != 8 || cfg.DailyLimit != 100 || cfg.Duration != 2*time.Hour ||
		cfg.RateLimit != 50 || cfg.RandomStartMax != 720 {
		t.Errorf("环境变量配置不符: %+v", cfg)
	}
}

func TestLoadConfigInvalid(t *testing.T) {
	t.Setenv("CONCURRENCY", "0")
	if _, err := loadConfig(); err == nil {
		t.Error("CONCURRENCY=0 应当报错")
	}
	t.Setenv("CONCURRENCY", "abc")
	if _, err := loadConfig(); err == nil {
		t.Error("CONCURRENCY=abc 应当报错")
	}
	t.Setenv("CONCURRENCY", "4")
	t.Setenv("DURATION", "abc")
	if _, err := loadConfig(); err == nil {
		t.Error("DURATION=abc 应当报错")
	}
	t.Setenv("DURATION", "")
	t.Setenv("RANDOM_START_MAX", "-5")
	if _, err := loadConfig(); err == nil {
		t.Error("RANDOM_START_MAX=-5 应当报错")
	}
}

func TestRandomStartMinutes(t *testing.T) {
	// 范围：0 <= mins < maxMinutes（默认 1440 = 当天任意时间）
	for i := 0; i < 500; i++ {
		m := randomStartMinutes(1440)
		if m < 0 || m >= 1440 {
			t.Fatalf("随机分钟越界: %d", m)
		}
	}
	if randomStartMinutes(0) != 0 {
		t.Error("max=0 时应为 0 点开始")
	}
	if randomStartMinutes(-1) != 0 {
		t.Error("负数应按 0 处理")
	}
	// 超过 24 小时应截断为全天
	if m := randomStartMinutes(5000); m < 0 || m >= 1440 {
		t.Fatalf("超过 24 小时未截断: %d", m)
	}
	// 时刻格式化
	if s := startTimeString(5*60 + 30); s != "05:30" {
		t.Errorf("startTimeString(330) = %q, want 05:30", s)
	}
	if s := startTimeString(0); s != "00:00" {
		t.Errorf("startTimeString(0) = %q, want 00:00", s)
	}
}

func TestSourcePoolCoolDown(t *testing.T) {
	pool := newSourcePool([]string{"http://a/1", "http://b/2"}, 3, time.Minute)

	// 初始可用
	if pool.Next() == nil {
		t.Fatal("初始状态应有可用源")
	}

	// 单次失败不应冷却
	src := pool.Next()
	pool.ReportFailure(src, errIdleTimeout)
	if pool.Next() == nil {
		t.Fatal("单次失败后仍应有可用源")
	}

	// 连续失败达到阈值后全部源冷却 -> Next 返回 nil
	for i := 0; i < 10; i++ { // 随机选择，最多 10 轮确保两个源都失败 3 次
		s := pool.Next()
		if s == nil {
			break
		}
		pool.ReportFailure(s, errIdleTimeout)
	}
	if pool.Next() != nil {
		t.Fatal("全部源连续失败后应返回 nil（冷却中）")
	}

	// 验证冷却中状态标记
	statuses := pool.Status()
	for _, s := range statuses {
		if !s.Cooling {
			t.Errorf("源 %s 应处于冷却状态", s.URL)
		}
	}
}

func TestLoadURLs(t *testing.T) {
	// 默认内置列表
	urls, err := loadURLs("")
	if err != nil || len(urls) == 0 {
		t.Fatalf("默认列表加载失败: %v", err)
	}

	// 自定义文件
	f := t.TempDir() + "/urls.txt"
	content := "# 注释\n\nhttp://example.com/a.bin\nhttp://example.com/b.bin\n"
	if err := os.WriteFile(f, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	urls, err = loadURLs(f)
	if err != nil || len(urls) != 2 || urls[0] != "http://example.com/a.bin" {
		t.Fatalf("自定义文件加载失败: %v, %v", urls, err)
	}

	// 空文件报错
	empty := t.TempDir() + "/empty.txt"
	os.WriteFile(empty, []byte("# only comment\n"), 0o644)
	if _, err := loadURLs(empty); err == nil {
		t.Error("空文件应当报错")
	}
}

func TestReportSpeedSlowCoolDown(t *testing.T) {
	pool := newSourcePool([]string{"http://a/1"}, 3, time.Minute)
	src := pool.Next()

	// 快下载不触发冷却
	pool.ReportSpeed(src, 100*(1<<20), 2*time.Second) // 50MB/s
	if pool.Next() == nil {
		t.Fatal("快速下载不应冷却")
	}

	// 第一次慢下载（4MB/s < 5MB/s 阈值）
	pool.ReportSpeed(src, 8*(1<<20), 2*time.Second)
	if pool.Next() == nil {
		t.Fatal("单次慢下载不应冷却")
	}

	// 第二次慢下载 -> 触发冷却 30 分钟
	pool.ReportSpeed(src, 8*(1<<20), 2*time.Second)
	if pool.Next() != nil {
		t.Fatal("连续慢下载应触发冷却")
	}

	// 快速下载应清零慢计数
	src2 := pool.sources[0]
	src2.cooledTill = time.Time{} // 手动解除冷却
	pool.ReportSpeed(src2, 100*(1<<20), 2*time.Second)
	if pool.Next() == nil {
		t.Fatal("快下载应清零慢计数并可用")
	}
}
