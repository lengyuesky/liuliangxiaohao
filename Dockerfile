# ---- 构建阶段 ----
FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -trimpath -o /trafficburner .

# ---- 运行阶段 ----
FROM alpine:3.20
# 仅需 CA 证书（HTTPS 源必需）；时区数据已内嵌在 Go 二进制中
RUN apk add --no-cache ca-certificates && \
    rm -rf /var/cache/apk/*
ENV TZ=Asia/Shanghai
COPY --from=builder /trafficburner /usr/local/bin/trafficburner
# 以非 root 用户运行
RUN adduser -D -u 10001 burner
USER burner
ENTRYPOINT ["/usr/local/bin/trafficburner"]
