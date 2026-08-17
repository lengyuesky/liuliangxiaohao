# 宽带下行流量消耗器

轻量 Go 工具：并发循环下载国内大文件并直接丢弃（零磁盘写入），消耗宽带下行流量（套餐达量、测速压测、设备稳定性测试）。Docker 一键部署，**无配置即可启动，适合长期挂机**，针对中国大陆网络优化。

> ⚠️ 仅用于消耗自己宽带的下行流量，请勿滥用他人网络资源。

## 特性

- 🇨🇳 内置 **12 个**实测高速的国内 CDN/镜像站大文件源（含 2.4GB 移动云盘大文件）；坏源自动冷却切换，**403/404 等永久失败源立即长冷却 30 分钟**不再反复撞墙；**慢源按限速/并发动态判定**（低于单连接分配带宽一半）自动冷却，下载中每 15 秒滑动窗口测速、慢速即换源，稳定跑满限速
- 💾 零磁盘写入（数据直接丢弃），不磨损 NAS/软路由闪存
- 🪶 镜像 ~24MB，运行内存 ~13MB（实测并发 4）
- 🔁 **长期运行（配额驱动）**：每日随机开始时刻（默认当天任意时间）+ 每日配额，达额自动暂停、次日重置后随机时刻再开始；容器重启立即继续当日下载，进程永不退出（`restart: unless-stopped` 守护）
- 🛡️ 连接空闲 60s 自动断开，TCP 拨号 10s 超时（坏源不卡 worker），优雅退出

## 快速开始（Compose 部署）

**方式一：直接部署（推荐，无需源码与构建）**

```bash
# 1. 获取 compose 文件（任选其一）
git clone https://github.com/lengyuesky/liuliangxiaohao.git && cd liuliangxiaohao
#   或仅下载：curl -O https://raw.githubusercontent.com/lengyuesky/liuliangxiaohao/main/docker-compose.yml

# 2. 启动（自动拉取 ghcr.io 镜像，amd64/arm64）
docker compose up -d

# 3. 查看统计（每 10 秒输出今日用量与实时速度）
docker logs -f trafficburner
```

**方式二：源码本地构建**

```bash
git clone https://github.com/lengyuesky/liuliangxiaohao.git && cd liuliangxiaohao
docker compose up -d --build   # 本地构建镜像后启动
```

日志示例（默认每日配额 100GB、当天任意时间随机开始）：

```
[统计] 今日 12.34/100 GB | 本次运行 10s | 当前速度 9.8 MB/s | 活跃连接 1/1
今日配额 100GB 已用完，8h30m 后自动恢复
[空闲] 今日 100.00/100 GB | 预计 7h30m 后恢复下载
今日随机开始时刻 15:47，4h13m 后开始下载
```

> 日志频率：下载运行中每 10 秒输出一次统计；空闲等待（配额用完/等待随机时刻）时每 1 小时输出一次心跳，避免刷屏。

## Compose 部署说明

`docker-compose.yml` 默认**直接拉取 GitHub Actions 构建的镜像**（`ghcr.io/lengyuesky/liuliangxiaohao:latest`），无配置即可启动；所有环境变量均有默认值，按需取消注释：

```yaml
services:
  trafficburner:
    image: ghcr.io/lengyuesky/liuliangxiaohao:latest
    # build: .              # 需要本地构建时取消注释（与 image 二选一）
    container_name: trafficburner
    restart: unless-stopped # 崩溃/重启后自动拉起，长期挂机
    environment:
      - TZ=Asia/Shanghai
      # - CONCURRENCY=8          # 并发下载数（默认 1）
      # - DAILY_LIMIT_GB=200     # 每日配额（默认 100），达额暂停、次日 0 点自动恢复；0=不限
      # - RATE_LIMIT=50          # 全局总限速 MB/s（默认 10）；0=不限
      # - RANDOM_START_MAX=720   # 每日随机开始时刻上限（分钟，默认 1440=当天任意时间）；0=0 点开始
      # - DURATION=2h            # 进程最长存活（墙钟，含等待）；0=长期运行
      # - URLS_FILE=/app/urls.txt # 自定义源列表
    # volumes:
    #   - ./urls.txt:/app/urls.txt:ro   # 自定义下载源（可选）
```

常用配置组合（每日配额 + 总限速 + 随机开始）：

```yaml
environment:
  - CONCURRENCY=8
  - DAILY_LIMIT_GB=200    # 每天最多 200GB
  - RATE_LIMIT=50         # 总速度不超过 50MB/s，不占满带宽
  - RANDOM_START_MAX=720  # 随机开始时刻限制在 0-12 点之间
```

常用命令：

```bash
docker compose up -d        # 启动（后台）
docker compose logs -f      # 查看统计日志
docker compose restart      # 应用配置修改后重启
docker compose down         # 停止并移除容器
```

> 修改 `docker-compose.yml` 后需 `docker compose up -d` 重新生效。

## 配置（全部可选，有默认值）

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `CONCURRENCY` | `1` | 并发下载连接数（默认 1 连接 + 限速已足够；需要更高速度时调大） |
| `DAILY_LIMIT_GB` | `100` | **每日配额**（GB，本地自然日 0 点重置），达额暂停、次日自动恢复；`0`=不限 |
| `RATE_LIMIT` | `10` | **全局总限速**（MB/s，所有连接共享）；`0`=不限 |
| `RANDOM_START_MAX` | `1440` | **每日随机开始时刻**上限（分钟，从 0 点起）：默认 `1440` = 当天任意时间随机（0:00-23:59）；如 `480` = 0-8 点之间随机；`0` = 0 点开始 |
| `DURATION` | `0` | 进程最长存活（墙钟，含等待，便于调试）；`0`=长期运行 |
| `URLS_FILE` | 空 | 自定义源列表文件路径，覆盖内置源 |

配置组合示例见 [Compose 部署说明](#compose-部署说明)。

## 运行规则（配额驱动，无窗口）

```
主循环：当日剩余配额下载 → 触发以下任一情况 → 等待恢复 → 继续
├─ 每日配额用完 ──► 等到次日 0 点（配额重置）→ 等到当天随机开始时刻（0 点起 0~N 分钟随机）→ 继续
└─ 信号 / DURATION ──► 输出汇总退出
```

- **启动/重启立即下载**：进程启动（含容器重启）后不等待随机时刻，直接下载当日剩余配额；随机开始时刻只在**每日配额重置后**生效
- **随机开始时刻**：每天不同，默认在当天任意时间（0:00-23:59）均匀随机，用 `RANDOM_START_MAX` 可收缩范围
- 配额暂停期间**零流量**；`docker stop` 优雅停止：停止下载 → 输出最终统计 → 干净退出

## 自定义下载源

复制 `urls.example.txt` 为 `urls.txt`（每行一个 URL，`#` 注释），在 `docker-compose.yml` 中取消对应注释挂载即可（见 [Compose 部署说明](#compose-部署说明)）。

内置源为固定版本链接（ISO/APK），官方更新后可能失效；程序会自动切换其他源，或用上述方式替换。

## 本地开发

```bash
go vet ./...   # 静态检查
go test ./...  # 单测：配置解析、调度窗口、每日配额、全局限速、下载容错
```

## 镜像构建

- **GitHub Actions**：推送到 `main` 或 `v*` tag 时自动构建并推送 `ghcr.io/<owner>/liuliangxiaohao`（amd64 + arm64），tag 与分支同名，`latest` 跟随 main
- **本地构建**：`docker compose up -d --build`；多架构：`docker buildx build --platform linux/amd64,linux/arm64 -t ghcr.io/<owner>/liuliangxiaohao:latest --push .`
- **国内加速**：拉基础镜像慢时配置 Docker 镜像加速器（`/etc/docker/daemon.json` 的 `registry-mirrors`）

## 工作原理

```
并发 worker ──► 随机取源 ──► HTTP GET ──► 数据丢弃（io.Discard）
                    ├─ 成功 ──► 记录速度，快源继续、慢源冷却，换源继续
                    ├─ 失败 ──► 403/404/418 等永久失败 → 立即长冷却 30 分钟，不再反复撞墙
                    │         └─ 其他（网络错误/5xx/超时）→ 连续失败 N 次 → 冷却（逐轮翻倍，封顶 30 分钟）
                    └─ 过慢 ──► 下载中每 15 秒滑动窗口测速，低于阈值（单连接分配带宽的一半，
                              不限速时 5MB/s）→ 换源；连续 2 次慢下载 → 冷却 30 分钟
```

- 所有连接共享同一令牌桶，`RATE_LIMIT` 为全局总速率
- 今日用量按本地自然日统计（`dayKey` 跨日自动重置），配额达额即暂停
- 慢源/坏源自动剔除后，剩余快源可稳定跑满 `RATE_LIMIT`
- 慢速阈值随环境自适应：限速时取"单连接理论分配带宽（RATE_LIMIT/CONCURRENCY）的一半"，避免把被限速的正常源误判为慢源（如 10MB/s 限速 4 并发时每连接仅分到 2.5MB/s，阈值自动降为 1.25MB/s）；不限速时固定 5MB/s
- 请求使用新版浏览器 UA（Chrome/138），规避 TUNA 等镜像站的旧版/非浏览器 UA 黑名单（403）

## 项目结构

```
main.go        # 入口：长期运行主循环、窗口/配额等待恢复、信号
config.go      # 环境变量配置解析
downloader.go  # 下载核心：并发、全局令牌桶限速、空闲保护
sources.go     # 内置国内源、随机选择与失败冷却
stats.go       # 原子流量统计（累计 + 今日）
```
