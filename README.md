# 宽带下行流量消耗器

轻量 Go 工具：并发循环下载国内大文件并直接丢弃（零磁盘写入），消耗宽带下行流量（套餐达量、测速压测、设备稳定性测试）。Docker 一键部署，**无配置即可启动**，针对中国大陆网络优化。

> ⚠️ 仅用于消耗自己宽带的下行流量，请勿滥用他人网络资源。

## 特性

- 🇨🇳 内置多个实测可达的国内 CDN/镜像站大文件源，坏源自动冷却切换
- 💾 零磁盘写入（数据直接丢弃），不磨损 NAS/软路由闪存
- 🪶 镜像 ~24MB，运行内存 ~13MB（实测并发 4）
- ⏰ 每日运行窗口（支持跨天）、流量配额、时长限制、每连接限速，全部环境变量可选
- 🛡️ 连接空闲 60s 自动断开，优雅退出

## 快速开始

```bash
# 本地构建启动（源码方式）
git clone https://github.com/lengyuesky/liuliangxiaohao.git
cd liuliangxiaohao
docker compose up -d --build

# 或直接拉取 GitHub Actions 构建的镜像（amd64/arm64）
docker run -d --name trafficburner --restart unless-stopped \
  ghcr.io/lengyuesky/liuliangxiaohao:latest

# 查看统计（每 10 秒输出累计流量与实时速度）
docker logs -f trafficburner
```

日志示例：

```
[统计] 本次运行 10s | 累计 12.34 GB | 当前速度 137.1 MB/s | 活跃连接 4/4
==== 最终统计 ====
总运行时长: 1h2m | 累计流量: 154.22 GB | 平均速度: 20.8 MB/s
```

## 配置（全部可选，有默认值）

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `CONCURRENCY` | `4` | 并发下载连接数，千兆可调大到 8-16 |
| `TRAFFIC_LIMIT_GB` | `0` | 总流量配额（GB），达到后退出；`0`=不限 |
| `DURATION` | `0` | 运行时长（`300` 秒或 `2h`）；`0`=不限 |
| `RATE_LIMIT` | `0` | 每连接限速（MB/s）；`0`=不限 |
| `SCHEDULE` | 空 | 每日窗口 `HH:MM-HH:MM`，支持跨天（如 `23:00-02:00`）；空=一直运行 |
| `URLS_FILE` | 空 | 自定义源列表文件路径，覆盖内置源 |

示例（`docker-compose.yml` 中取消注释即可）：

```yaml
environment:
  - CONCURRENCY=8
  - TRAFFIC_LIMIT_GB=200   # 本月目标 200GB
  - SCHEDULE=23:00-07:00   # 夜间跑
```

## 自定义下载源

复制 `urls.example.txt` 为 `urls.txt`（每行一个 URL，`#` 注释），挂载进容器：

```yaml
volumes:
  - ./urls.txt:/app/urls.txt:ro
environment:
  - URLS_FILE=/app/urls.txt
```

内置源为固定版本链接（ISO/APK），官方更新后可能失效；程序会自动切换其他源，或用上述方式替换。

## 本地开发

```bash
go vet ./...   # 静态检查
go test ./...  # 单测：配置解析、调度窗口、源池冷却、下载容错、限速精度
```

## 镜像构建

- **GitHub Actions**：推送到 `main` 或 `v*` tag 时自动构建并推送 `ghcr.io/<owner>/liuliangxiaohao`（amd64 + arm64），tag 与分支同名，`latest` 跟随 main
- **本地构建**：`docker compose up -d --build`；多架构：`docker buildx build --platform linux/amd64,linux/arm64 -t ghcr.io/<owner>/liuliangxiaohao:latest --push .`
- **国内加速**：拉基础镜像慢时配置 Docker 镜像加速器（`/etc/docker/daemon.json` 的 `registry-mirrors`）

## 工作原理

```
并发 worker ──► 随机取源 ──► HTTP GET ──► 数据丢弃（io.Discard）
                    ├─ 成功 ──► 换源继续
                    └─ 失败 ──► 连续失败 N 次 → 冷却（逐轮翻倍，封顶 30 分钟）→ 重试
```

- 窗口外进程休眠，零流量；配额/时长达成后退出（exit 0），`restart: unless-stopped` 可自动重启
- `docker stop` 优雅停止：停止下载 → 输出最终统计 → 干净退出

## 项目结构

```
main.go        # 入口：调度窗口、信号、会话编排
config.go      # 环境变量配置解析
downloader.go  # 下载核心：并发、令牌桶限速、空闲保护
sources.go     # 内置国内源、随机选择与失败冷却
stats.go       # 原子流量统计
```
