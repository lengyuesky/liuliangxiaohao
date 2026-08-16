package main

import (
	"os"
	"testing"
	"time"
)

// at 构造本地时区的指定时刻。
func at(h, m, s int) time.Time {
	return time.Date(2026, 8, 16, h, m, s, 0, time.Local)
}

func TestParseWindow(t *testing.T) {
	cases := []struct {
		in     string
		wantOK bool
		start  int
		end    int
	}{
		{"01:00-07:00", true, 3600, 7 * 3600},
		{"23:00-02:00", true, 23 * 3600, 2 * 3600}, // 跨天
		{"00:00-23:59", true, 0, 23*3600 + 59*60},
		{"", false, 0, 0},
		{"01:00", false, 0, 0},
		{"01:00-", false, 0, 0},
		{"25:00-26:00", false, 0, 0},
		{"1:00-2:00", false, 0, 0}, // 必须 HH:MM
		{"01:00-01:00", false, 0, 0},
		{"01:60-02:00", false, 0, 0},
	}
	for _, c := range cases {
		w, err := parseWindow(c.in)
		if c.wantOK && (err != nil || w.Start != c.start || w.End != c.end) {
			t.Errorf("parseWindow(%q) = %+v, %v; want start=%d end=%d", c.in, w, err, c.start, c.end)
		}
		if !c.wantOK && err == nil {
			t.Errorf("parseWindow(%q) 应当报错", c.in)
		}
	}
}

func TestWindowContains(t *testing.T) {
	w, _ := parseWindow("01:00-07:00")
	wn, _ := parseWindow("23:00-02:00") // 跨天

	cases := []struct {
		w    *Window
		t    time.Time
		want bool
	}{
		{w, at(0, 59, 59), false},
		{w, at(1, 0, 0), true},
		{w, at(6, 59, 59), true},
		{w, at(7, 0, 0), false},
		{wn, at(22, 59, 59), false},
		{wn, at(23, 0, 0), true},
		{wn, at(1, 59, 59), true},
		{wn, at(2, 0, 0), false},
		{wn, at(12, 0, 0), false},
	}
	for _, c := range cases {
		if got := c.w.Contains(c.t); got != c.want {
			t.Errorf("Window(%s).Contains(%v) = %v, want %v", c.w, c.t, got, c.want)
		}
	}
}

func TestWindowNextStart(t *testing.T) {
	w, _ := parseWindow("01:00-07:00")
	wn, _ := parseWindow("23:00-02:00") // 跨天

	cases := []struct {
		w    *Window
		t    time.Time
		want time.Duration
	}{
		{w, at(0, 0, 0), time.Hour},                        // 窗口前 1 小时
		{w, at(3, 0, 0), 0},                                // 窗口内
		{w, at(7, 0, 0), 18 * time.Hour},                   // 窗口刚结束，等明天 01:00
		{w, at(20, 30, 0), 4*time.Hour + 30*time.Minute},   // 等到次日 01:00
		{wn, at(22, 0, 0), time.Hour},                      // 跨天窗口开始前 1 小时
		{wn, at(0, 30, 0), 0},                              // 跨天窗口内
		{wn, at(12, 0, 0), 11 * time.Hour},                 // 等到 23:00
		{wn, at(23, 30, 0), 23*time.Hour + 30*time.Minute}, // 跨天窗口内但已过开始，等明天 23:00
	}
	for _, c := range cases {
		if got := c.w.NextStart(c.t); got != c.want {
			t.Errorf("Window(%s).NextStart(%v) = %v, want %v", c.w, c.t, got, c.want)
		}
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	// 清空相关环境变量
	for _, k := range []string{"CONCURRENCY", "DAILY_LIMIT_GB", "DURATION", "RATE_LIMIT",
		"SCHEDULE", "URLS_FILE", "MAX_FAILURES", "LOG_INTERVAL", "COOLDOWN"} {
		os.Unsetenv(k)
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	// 默认：并发 1、每日配额 100GB、总限速 10MB/s
	if cfg.Concurrency != 1 || cfg.DailyLimit != 100 || cfg.Duration != 0 ||
		cfg.RateLimit != 10 || cfg.Schedule != nil || cfg.MaxFailures != 5 {
		t.Errorf("默认配置不符: %+v", cfg)
	}
}

func TestLoadConfigEnv(t *testing.T) {
	t.Setenv("CONCURRENCY", "8")
	t.Setenv("DAILY_LIMIT_GB", "100")
	t.Setenv("DURATION", "2h")
	t.Setenv("RATE_LIMIT", "50")
	t.Setenv("SCHEDULE", "23:00-02:00")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Concurrency != 8 || cfg.DailyLimit != 100 || cfg.Duration != 2*time.Hour ||
		cfg.RateLimit != 50 || cfg.Schedule == nil || cfg.Schedule.Start != 23*3600 {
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
	t.Setenv("SCHEDULE", "25:00-02:00")
	if _, err := loadConfig(); err == nil {
		t.Error("非法 SCHEDULE 应当报错")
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

func TestRandomWindowValid(t *testing.T) {
	// 多次生成，验证窗口始终合法：Start < End、不跨天、时长 4-10 小时
	for i := 0; i < 500; i++ {
		w := randomWindow()
		if w.Start >= w.End {
			t.Fatalf("窗口非法: %+v", w)
		}
		if w.End > 24*3600 {
			t.Fatalf("窗口跨天: %+v", w)
		}
		hours := (w.End - w.Start) / 3600
		if hours < randomWinMinHours || hours > randomWinMaxHours {
			t.Fatalf("时长非法: %+v (%d 小时)", w, hours)
		}
		if w.Start%3600 != 0 {
			t.Fatalf("开始时间应为整点: %+v", w)
		}
	}
}

func TestRandomWindowDailyChange(t *testing.T) {
	r := &RandomWindow{}
	d1 := time.Date(2026, 8, 16, 10, 0, 0, 0, time.Local)
	d2 := time.Date(2026, 8, 17, 10, 0, 0, 0, time.Local)

	w1a := r.Get(d1)
	w1b := r.Get(d1)
	if w1a != w1b {
		t.Error("同一天应返回同一窗口实例")
	}
	w2 := r.Get(d2)
	if w2 == w1a {
		t.Error("跨天应重新生成窗口")
	}
}
