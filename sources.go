package main

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"
)

// defaultURLs 内置下载源列表，全部为实测可达的国内 CDN/镜像站大文件。
// 说明：
//   - 版本类链接（ISO/APK）官方更新后可能失效，可通过 URLS_FILE 自定义替换；
//   - 镜像站（TUNA 等）对旧版/非浏览器 UA 会返回 403，程序已使用新版浏览器 UA；
//   - 程序内置慢源自动冷却与永久失败（403/404 等）长冷却，坏源不会长期占坑。
var defaultURLs = []string{
	// ---- 国内大厂 CDN 安装包/视频（稳定、速度快）----
	// 学习强国 APK（阿里 CDN，约 280MB）
	"https://wirelesscdn-download.xuexi.cn/publish/xuexi_android/latest/xuexi_android_10002068.apk",
	// QQ 音乐安装包（腾讯 CDN，动态版本，URL 长期稳定）
	"https://dldir1.qq.com/music/clntupate/QQMusic_Setup.exe",
	// 微信 PC 安装包（腾讯 CDN，动态版本）
	"https://dldir1v6.qq.com/weixin/Windows/WeChatSetup.exe",
	// 移动云盘大文件（中国移动 CDN，约 2.4GB，长期稳定）
	"https://yun.mcloud.139.com/hongseyunpan/2.43G.zip",
	// 朝夕光年游戏视频（字节跳动 CDN，约 49MB）
	"https://lf5-j1gamecdn-cn.dailygn.com/obj/lf-game-lf/gdl_app_2682/1233880772355.mp4",
	// 今日头条视频（字节跳动 CDN，约 21MB）
	"https://lf9-static.bytednsdoc.com/obj/eden-cn/uhbfnupkbps/video/earth_v6.mp4",
	// 快手视频（快手 CDN，约 24MB）
	"https://alimov2.a.kwimgs.com/upic/2024/11/18/17/BMjAyNDExMTgxNzM0NTFfMjQ2MzY1ODI4MV8xNDg5NTc1NTQwNDBfMl8z_b_Ba0e085802ad867415b13e560bab69dd2.mp4",
	// 爱奇艺客户端（爱奇艺 CDN，约 40MB）
	"https://static-d.iqiyi.com/ext/common/iQIYIMedia_000.dmg",

	// ---- 高校/开源镜像站（大 ISO，多冗余）----
	// 网易镜像，Ubuntu 24.04 桌面版 ISO 约 6GB
	"https://mirrors.163.com/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 腾讯云镜像，Debian 12.7 DVD ISO 约 4GB
	"https://mirrors.cloud.tencent.com/debian-cd/current/amd64/iso-dvd/debian-12.7.0-amd64-DVD-1.iso",
	// 华为云镜像，Ubuntu 24.04 桌面版 ISO 约 6GB
	"https://mirrors.huaweicloud.com/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 清华 TUNA 镜像，Ubuntu 24.04 桌面版 ISO 约 6GB（注意：TUNA 会拦截旧版/非浏览器 UA）
	"https://mirrors.tuna.tsinghua.edu.cn/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
}

// 慢源判定常量（阈值由 newSourcePool 按限速/并发动态计算，见 SetSlowThreshold）
const (
	slowMaxCount  = 2                // 连续 2 次慢下载触发冷却
	slowCoolDown  = 30 * time.Minute // 慢源冷却时长
	permanentCool = 30 * time.Minute // 永久失败（403/404 等）冷却时长，重试无意义
)

// Source 单个下载源及其运行状态。
type Source struct {
	URL        string
	fails      int       // 连续失败次数
	cooledTill time.Time // 冷却截止时间
	okCount    int64     // 成功次数
	failCount  int64     // 失败次数
	lastErr    string    // 最近一次错误
	slowCount  int       // 连续慢下载次数
}

// SourcePool 下载源池，负责随机选择与失败冷却。
type SourcePool struct {
	mu            sync.Mutex
	sources       []*Source
	maxFailures   int
	coolDown      time.Duration
	slowThreshold float64 // 慢速判定阈值（字节/秒），由 SetSlowThreshold 按限速环境设置
}

// newSourcePool 从 URL 列表创建源池。
func newSourcePool(urls []string, maxFailures int, coolDown time.Duration) *SourcePool {
	p := &SourcePool{maxFailures: maxFailures, coolDown: coolDown, slowThreshold: slowSpeedThreshold}
	for _, u := range urls {
		p.sources = append(p.sources, &Source{URL: u})
	}
	return p
}

// SetSlowThreshold 设置慢速判定阈值（字节/秒）。阈值应基于限速与并发计算：
// 单连接理论分配 = RATE_LIMIT/CONCURRENCY，源实际速度低于其一半即视为慢。
func (p *SourcePool) SetSlowThreshold(bps float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slowThreshold = bps
}

// Next 随机返回一个当前可用的源；全部在冷却中时返回 nil。
func (p *SourcePool) Next() *Source {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	var avail []*Source
	for _, s := range p.sources {
		if now.After(s.cooledTill) {
			avail = append(avail, s)
		}
	}
	if len(avail) == 0 {
		return nil
	}
	return avail[rand.IntN(len(avail))]
}

// ReportSuccess 记录一次成功下载。
func (p *SourcePool) ReportSuccess(s *Source) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s.okCount++
	s.fails = 0
	s.lastErr = ""
}

// ReportSpeed 记录一次完整下载的实测速度（字节/耗时）；连续慢下载触发冷却，
// 避免慢源长期占坑导致整体速度达不到限速。
func (p *SourcePool) ReportSpeed(s *Source, bytes int64, elapsed time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if elapsed <= 0 {
		return
	}
	if float64(bytes)/elapsed.Seconds() < p.slowThreshold {
		s.slowCount++
		if s.slowCount >= slowMaxCount {
			s.cooledTill = time.Now().Add(slowCoolDown)
			s.slowCount = 0
		}
	} else {
		s.slowCount = 0
	}
}

// ReportFailure 记录一次失败；连续失败达到阈值后进入冷却，冷却时间随轮次递增（翻倍封顶 30 分钟）。
func (p *SourcePool) ReportFailure(s *Source, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s.failCount++
	s.fails++
	s.lastErr = err.Error()
	if s.fails >= p.maxFailures {
		mult := uint(1)
		if s.fails/p.maxFailures > 1 {
			mult = uint(s.fails / p.maxFailures)
			if mult > 30 { // 封顶 30 倍基础冷却
				mult = 30
			}
		}
		d := p.coolDown * time.Duration(mult)
		s.cooledTill = time.Now().Add(d)
	}
}

// ReportPermanentFailure 记录确定性失败（403/404/418 等，重试结果不会改变）：
// 立即长冷却，避免反复撞墙浪费连接与时间。
func (p *SourcePool) ReportPermanentFailure(s *Source, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s.failCount++
	s.lastErr = err.Error()
	s.cooledTill = time.Now().Add(permanentCool)
}

// Count 返回源数量。
func (p *SourcePool) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.sources)
}

// Status 返回各源当前状态（用于日志输出）。
func (p *SourcePool) Status() []SourceStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]SourceStatus, 0, len(p.sources))
	for _, s := range p.sources {
		st := SourceStatus{
			URL:     s.URL,
			OK:      s.okCount,
			Fail:    s.failCount,
			Cooling: time.Now().Before(s.cooledTill),
			LastErr: s.lastErr,
		}
		out = append(out, st)
	}
	return out
}

// SourceStatus 源状态的只读快照。
type SourceStatus struct {
	URL     string
	OK      int64
	Fail    int64
	Cooling bool
	LastErr string
}

// loadURLs 加载 URL 列表：优先 URLS_FILE（每行一个，# 开头为注释），否则用内置列表。
func loadURLs(path string) ([]string, error) {
	if path == "" {
		return defaultURLs, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("打开 URLS_FILE %s 失败: %w", path, err)
	}
	defer f.Close()

	var urls []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		urls = append(urls, line)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("读取 URLS_FILE %s 失败: %w", path, err)
	}
	if len(urls) == 0 {
		return nil, fmt.Errorf("URLS_FILE %s 中没有有效 URL", path)
	}
	return urls, nil
}
