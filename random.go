package main

import (
	"math/rand/v2"
	"time"
)

// randomStartMinutes 生成当日随机开始时刻（当天 0 点起的分钟数）：
// 在 0 ~ maxMinutes-1 分钟之间均匀随机；maxMinutes <= 0 表示 0 点开始。
// 默认 1440 = 当天任意时间随机（0:00-23:59）。
func randomStartMinutes(maxMinutes int) int {
	if maxMinutes <= 0 {
		return 0
	}
	if maxMinutes > 24*60 {
		maxMinutes = 24 * 60
	}
	return rand.IntN(maxMinutes)
}

// startTimeString 输出随机开始时刻的 HH:MM 形式。
func startTimeString(mins int) string {
	return time.Date(0, 1, 1, mins/60, mins%60, 0, 0, time.Local).Format("15:04")
}
