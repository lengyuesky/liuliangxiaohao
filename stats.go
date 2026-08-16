package main

import (
	"sync"
	"sync/atomic"
	"time"
)

// Stats 全局流量统计（并发安全）。
type Stats struct {
	totalBytes atomic.Int64 // 累计下载字节数（进程生命周期）
	active     atomic.Int64 // 当前活跃下载数
	start      time.Time    // 程序启动时间
	runTotal   atomic.Int64 // 累计运行时长（纳秒，不含调度休眠）

	mu       sync.Mutex
	lastTime time.Time // 上次统计快照时间
	lastByte int64     // 上次统计快照字节数

	dayMu    sync.Mutex
	dayKey   int   // 本地自然日序号（见 dayKeyOf）
	dayBytes int64 // 今日已用字节数
}

// dayKeyOf 计算本地时区下的自然日序号（跨年不重复）。
func dayKeyOf(t time.Time) int {
	return t.Year()*400 + t.YearDay()
}

// newStats 创建统计器。
func newStats() *Stats {
	now := time.Now()
	return &Stats{start: now, lastTime: now, dayKey: dayKeyOf(now)}
}

// AddBytes 累加下载字节数（含今日计数，跨日自动重置）。
func (s *Stats) AddBytes(n int64) {
	s.totalBytes.Add(n)
	s.dayMu.Lock()
	if k := dayKeyOf(time.Now()); k != s.dayKey {
		s.dayKey = k
		s.dayBytes = 0
	}
	s.dayBytes += n
	s.dayMu.Unlock()
}

// DayBytes 返回今日（本地自然日）已消耗字节数。
func (s *Stats) DayBytes() int64 {
	s.dayMu.Lock()
	if k := dayKeyOf(time.Now()); k != s.dayKey {
		s.dayKey = k
		s.dayBytes = 0
	}
	b := s.dayBytes
	s.dayMu.Unlock()
	return b
}

// TotalBytes 返回累计下载字节数。
func (s *Stats) TotalBytes() int64 {
	return s.totalBytes.Load()
}

// IncActive / DecActive 维护活跃下载计数。
func (s *Stats) IncActive() { s.active.Add(1) }
func (s *Stats) DecActive() { s.active.Add(-1) }

// Active 返回当前活跃下载数。
func (s *Stats) Active() int64 { return s.active.Load() }

// AddRun 累加运行时长。
func (s *Stats) AddRun(d time.Duration) { s.runTotal.Add(int64(d)) }

// RunTotal 返回累计运行时长。
func (s *Stats) RunTotal() time.Duration { return time.Duration(s.runTotal.Load()) }

// Snapshot 返回 (累计GB, 自上次快照以来的瞬时速度 MB/s)。
func (s *Stats) Snapshot() (totalGB float64, speedMBps float64) {
	now := time.Now()
	cur := s.TotalBytes()
	s.mu.Lock()
	defer s.mu.Unlock()
	totalGB = float64(cur) / (1 << 30)
	elapsed := now.Sub(s.lastTime).Seconds()
	if elapsed > 0 {
		speedMBps = float64(cur-s.lastByte) / (1 << 20) / elapsed
	}
	s.lastTime = now
	s.lastByte = cur
	return
}

// Elapsed 返回程序启动以来的总耗时（含休眠）。
func (s *Stats) Elapsed() time.Duration { return time.Since(s.start) }
