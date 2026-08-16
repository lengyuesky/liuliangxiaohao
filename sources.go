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

// defaultURLs 内置下载源列表，均为中国大陆网络实测可达的 CDN/镜像站大文件。
// 说明：版本类链接（ISO）官方更新后可能失效，可通过 URLS_FILE 自定义替换；
// 安装包类链接（微信/QQ音乐等）为动态版本，URL 长期稳定。
var defaultURLs = []string{
	// ---- 商业 CDN 安装包（速度快、URL 稳定）----
	// 腾讯 CDN，游戏安装包约 2GB，多线路自适应
	"https://dlied4.myapp.com/myapp/1104466820/cos.release-40109/10040714_com.tencent.tmgp.sgame_a2480356_8.2.1.9_F0BvnI.apk",
	// 阿里 CDN，学习强国 APK 约 280MB
	"https://wirelesscdn-download.xuexi.cn/publish/xuexi_android/latest/xuexi_android_10002068.apk",
	// 腾讯 CDN，微信 PC 安装包（动态版本，URL 长期稳定）
	"https://dldir1.qq.com/weixin/Windows/WeChatSetup.exe",
	// 腾讯 CDN 备用线路（微信）
	"https://dldir1v6.qq.com/weixin/Windows/WeChatSetup.exe",
	// 腾讯 CDN，QQ 音乐安装包（动态版本）
	"https://dldir1.qq.com/music/clntupate/QQMusic_Setup.exe",

	// ---- 高校/开源镜像站（大 ISO，多冗余）----
	// 清华 TUNA 镜像，Ubuntu 24.04 桌面版 ISO 约 6GB
	"https://mirrors.tuna.tsinghua.edu.cn/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 华为云镜像，Ubuntu 24.04 桌面版 ISO 约 6GB
	"https://mirrors.huaweicloud.com/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 中科大 USTC 镜像，Ubuntu 24.04 桌面版 ISO
	"https://mirrors.ustc.edu.cn/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 网易镜像，Ubuntu 24.04 桌面版 ISO
	"https://mirrors.163.com/ubuntu-releases/24.04/ubuntu-24.04.4-desktop-amd64.iso",
	// 清华 TUNA 镜像，Debian 13 安装 DVD ISO 约 4GB
	"https://mirrors.tuna.tsinghua.edu.cn/debian-cd/current/amd64/iso-dvd/debian-13.6.0-amd64-DVD-1.iso",
	// 华为云镜像，Debian 13 安装 DVD ISO
	"https://mirrors.huaweicloud.com/debian-cd/current/amd64/iso-dvd/debian-13.6.0-amd64-DVD-1.iso",
	// 华为云镜像，Rocky Linux 9.5 DVD ISO 约 10GB
	"https://mirrors.huaweicloud.com/rocky/9.5/isos/x86_64/Rocky-9.5-x86_64-dvd.iso",

	// ---- 测速文件 ----
	// 浙江大学测速文件 1000MB（教育网）
	"http://speedtest.zju.edu.cn/1000M",
	// Cloudflare 官方测速 1GB（部分家庭网络可达，作为备用源）
	"https://speed.cloudflare.com/__down?during=download&bytes=1073741824",
}

// Source 单个下载源及其运行状态。
type Source struct {
	URL        string
	fails      int       // 连续失败次数
	cooledTill time.Time // 冷却截止时间
	okCount    int64     // 成功次数
	failCount  int64     // 失败次数
	lastErr    string    // 最近一次错误
}

// SourcePool 下载源池，负责随机选择与失败冷却。
type SourcePool struct {
	mu          sync.Mutex
	sources     []*Source
	maxFailures int
	coolDown    time.Duration
}

// newSourcePool 从 URL 列表创建源池。
func newSourcePool(urls []string, maxFailures int, coolDown time.Duration) *SourcePool {
	p := &SourcePool{maxFailures: maxFailures, coolDown: coolDown}
	for _, u := range urls {
		p.sources = append(p.sources, &Source{URL: u})
	}
	return p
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
