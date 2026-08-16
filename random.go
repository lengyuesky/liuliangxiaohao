package main

import (
	"math/rand/v2"
	"time"
)

// randomStartDelay 生成每日随机启动延迟：0 ~ maxMinutes 分钟随机。
// 每日配额重置（0 点）后等待该延迟再开始下载，避免每天整点启动过于规律；
// maxMinutes <= 0 表示不延迟（立即开始）。
func randomStartDelay(maxMinutes int) time.Duration {
	if maxMinutes <= 0 {
		return 0
	}
	return time.Duration(rand.IntN(maxMinutes)) * time.Minute
}
