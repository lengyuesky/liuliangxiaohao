package main

import (
	"log"
	"math/rand/v2"
	"sync"
	"time"
)

// 随机窗口参数
const (
	randomWinMinStart = 0  // 最早开始 00:00
	randomWinMaxStart = 20 // 最晚开始 20:00（保证窗口不跨天）
	randomWinMinHours = 4  // 最短时长 4 小时
	randomWinMaxHours = 10 // 最长时长 10 小时
)

// RandomWindow 每日随机窗口：未配置 SCHEDULE 时使用，
// 每天生成一个随机时段（开始 0-20 点、时长 4-10 小时），跨天自动重新生成。
type RandomWindow struct {
	mu  sync.Mutex
	day int // 当前生效的日期 key（见 dayKeyOf）
	win *Window
}

// Get 返回指定时间所在日期的随机窗口（同一天返回同一窗口，跨天重新生成）。
func (r *RandomWindow) Get(now time.Time) *Window {
	r.mu.Lock()
	defer r.mu.Unlock()
	if k := dayKeyOf(now); k != r.day {
		r.day = k
		r.win = randomWindow()
		log.Printf("今日随机窗口: %s（%d 小时）", r.win, (r.win.End-r.win.Start)/3600)
	}
	return r.win
}

// randomWindow 生成一个当天合法的随机窗口（不跨天）：
// 开始时间 00:00-20:00 随机整点，时长 4-10 小时随机。
func randomWindow() *Window {
	for {
		start := randomWinMinStart + rand.IntN(randomWinMaxStart-randomWinMinStart+1)
		hours := randomWinMinHours + rand.IntN(randomWinMaxHours-randomWinMinHours+1)
		if start+hours <= 24 {
			return &Window{Start: start * 3600, End: (start + hours) * 3600}
		}
	}
}
