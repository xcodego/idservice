# idservice

基于 Go 实现的 **16 位固定长度**分布式发号服务（类雪花满空间编码），提供 gRPC 服务端（单个/批量发号）与 Go SDK 客户端。ID 全部落在 JavaScript 安全整数范围内，前端可直接使用。

---

## 1. 服务介绍

### 核心特性
- **固定 16 位数字**：ID 范围为 `1,000,000,000,000,000` ~ `9,007,199,254,740,991`（即 `2^53 - 1`），严格 16 位。
- **JavaScript 安全**：所有 ID 都 <= `Number.MAX_SAFE_INTEGER`，JS / TS 前端无需 BigInt 或字符串即可精确处理。
- **约 50 年不重号**：固定纪元 `2026-01-01 00:00:00 UTC`，最大支持 **约 50.03 年**（`1,578,706,477` 秒）。
- **4 节点部署**：`worker_id` 范围为 **`1 ~ 4`**，支持命令行参数、环境变量或 Kubernetes StatefulSet `POD_NAME` 自动解析。
- **时钟回拨保护**：<= 5 秒回拨自动等待追平；> 5 秒回拨或超出时间跨度返回错误，杜绝重号。
- **启动 5 秒预热保护**：服务启动后前 5 秒内，`Id` 一律返回 `-1`、`Ids` 一律返回 `[-1]`（无 gRPC 错误），既可用于健康检查确认进程存活，也可防止容器同秒重启导致重号。
- **支持反解**：通过 `server.Parse(id)` 可 \(O(1)\) 还原生成时间、`worker_id`（1~4）与序列号。

### 编码公式
```text
ID = 10^15 + (relSec * 4 + (workerID - 1)) * 1_268_000 + seq
```
- `relSec`：相对 `2026-01-01 00:00:00 UTC` 的秒数（`0 ~ 1,578,706,476`）
- `workerID`：机器编号（`1 ~ 4`，内部映射为槽位 `0 ~ 3`）
- `seq`：单机每秒序列号（`0 ~ 1,267,999`）

### 设计取舍
为保证 JavaScript 能精确处理，ID 上限限定为 `2^53 - 1`。相比 16 位满空间（每台 140 万/秒），每台调整为 **126.8 万/秒**，4 台合计约 **507 万/秒**，同时时间跨度约 50 年，满足需求。

### 目录结构
```text
.
├── main.go              # gRPC 服务端启动入口（无配置文件，支持参数/环境变量/POD_NAME）
├── server/
│   ├── generator.go     # 16 位核心发号器与 Parse 反解
│   └── grpc.go          # gRPC 服务实现（Id / Ids，内置 5 秒预热返回 -1）
└── sdk/
    ├── idservice.proto  # gRPC 接口定义
    └── client.go        # Go SDK（多地址 round_robin、故障重试、-1 换节点重试、本地缓存）
```

---

## 2. 性能指标

### 理论产能
| 维度 | 数值 |
| :--- | :--- |
| 单机峰值 | **1,268,000 ID/秒**（约 126.8 万/秒） |
| 4 台集群总峰值 | **5,072,000 ID/秒**（约 507 万/秒） |
| 4 台集群单日总产能 | 约 **4,382 亿** ID/天 |
| 单次批量上限 (`Ids`) | **10,000** 个/次 |

### 实测基准（Apple M5, `go test -bench=. -benchmem ./server/...`）
```text
BenchmarkNextID-10    21112604    743.2 ns/op    0 B/op    0 allocs/op
```
- 核心发号器零内存分配（`0 B/op`, `0 allocs/op`），单次耗时约 **660 ~ 750 ns**（多次运行有波动）。
- 业务侧使用 SDK 并开启**本地缓存**后，`cli.Id(ctx)` 直接从本地内存缓冲读取，延迟为纳秒级，后台通过 `Ids` 批量异步补货，可轻松打满集群吞吐。

---

## 3. 如何部署

服务不使用配置文件，全部通过**命令行参数**与**环境变量**配置。

### 配置项与优先级
`worker_id` 解析优先级：**`-worker-id` 参数 > `IDSERVICE_WORKER_ID` 环境变量 > `POD_NAME` 环境变量**（未设置或超出 `1~4` 时拒绝启动）。

| 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `-addr` | `IDSERVICE_ADDR` | `:9090` | gRPC 监听地址 |
| `-worker-id` | `IDSERVICE_WORKER_ID` | 必填（或由 `POD_NAME` 推导） | 机器编号，必须为 `1`、`2`、`3`、`4` |
| - | `POD_NAME` | - | StatefulSet Pod 名（如 `idservice-1` ~ `idservice-4` 直接对应 `worker_id=1~4`） |
| `-shutdown-timeout` | `IDSERVICE_SHUTDOWN_TIMEOUT` | `10s` | `SIGINT`/`SIGTERM` 优雅退出超时 |

### 方式一：二进制直接运行（4 台机器分别指定 `1`~`4`）
```bash
go build -o idservice .

# 机器 1
./idservice -addr :9090 -worker-id 1
# 或通过环境变量
IDSERVICE_ADDR=:9090 IDSERVICE_WORKER_ID=1 ./idservice
```

### 方式二：Docker 部署
示例 `Dockerfile`：
```dockerfile
FROM golang:1.26 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/idservice .

FROM gcr.io/distroless/static
COPY --from=build /out/idservice /idservice
EXPOSE 9090
ENTRYPOINT ["/idservice"]
```
4 台宿主机分别运行（注意每台指定不同 `IDSERVICE_WORKER_ID`）：
```bash
docker run -d --name idservice -p 9090:9090 \
  -e IDSERVICE_WORKER_ID=1 \
  --restart unless-stopped \
  idservice:latest
```

### 方式三：Kubernetes StatefulSet 部署（推荐）
使用 `StatefulSet`（`replicas: 4`，Kubernetes 1.27+ 支持通过 `ordinals.start: 1` 让 Pod 序号从 1 开始），通过 Downward API 注入 `POD_NAME`，程序会直接将 `idservice-1` ~ `idservice-4` 解析为 `worker_id` `1` ~ `4`：
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: idservice
spec:
  serviceName: idservice-headless
  replicas: 4
  ordinals:
    start: 1
  selector:
    matchLabels:
      app: idservice
  template:
    metadata:
      labels:
        app: idservice
    spec:
      containers:
        - name: idservice
          image: idservice:latest
          ports:
            - containerPort: 9090
          env:
            - name: IDSERVICE_ADDR
              value: ":9090"
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
```

### 部署注意事项
- **严禁重复 `worker_id`**：4 个实例必须严格对应 `1`、`2`、`3`、`4`。
- **宿主机开启 NTP**：时间戳依赖系统时钟，确保节点间时钟同步。
- **启动 5 秒预热**：新实例启动后 5 秒内返回 `-1`，SDK 会自动跳过并重试其他健康节点。

---

## 4. SDK 使用方式

SDK 内置 **多地址 `round_robin` 负载均衡**、**故障自动重试**、**预热 `-1` 换节点重试**、**Keepalive** 以及 **本地批量预取缓存**。

### 基本用法（推荐：开启本地缓存）
```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"idservice/sdk"
)

func main() {
	addrs := []string{
		"10.0.0.1:9090",
		"10.0.0.2:9090",
		"10.0.0.3:9090",
		"10.0.0.4:9090",
	}

	cli, err := sdk.NewClient(
		addrs,
		sdk.WithLocalCache(1000, 300),    // 每次预取 1000 个，余量 < 300 时异步补货（默认开启）
		sdk.WithMaxRetries(4),            // 故障或命中预热节点(-1)时最多尝试 4 次
		sdk.WithRPCTimeout(time.Second),  // 单次 RPC 默认超时
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cli.Close()

	ctx := context.Background()

	// 获取单个 16 位 ID（优先走本地缓存）
	id, err := cli.Id(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("single id:", id)

	// 批量获取 16 位 ID（直接走 gRPC round_robin，上限 10000）
	ids, err := cli.Ids(ctx, 100)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("batch count:", len(ids))
}
```

### 可选配置（`sdk.Option`）
- `sdk.WithLocalCache(batchSize, lowWater)`：开启/调整本地缓存批量大小与低水位阈值（默认 `1000, 300`）。
- `sdk.WithoutLocalCache()`：关闭本地缓存，每次 `Id(ctx)` 直接走 gRPC。
- `sdk.WithMaxRetries(n)`：设置网络异常或命中 `-1` 预热节点时的最大尝试次数（默认 `3`）。
- `sdk.WithRPCTimeout(d)`：设置单次 RPC 默认超时（默认 `1s`）。
- `sdk.WithDialOptions(opts...)`：追加自定义 `grpc.DialOption`（如 TLS 凭证）。

### 错误说明
- `sdk.ErrServerWarmingUp`：重试耗尽后所有命中的节点均处于启动 5 秒预热期（返回 `-1`）。
- `sdk.ErrClientClosed`：客户端已调用 `Close()`。

### JavaScript 使用说明
- 所有 ID 都在 `Number.MAX_SAFE_INTEGER`（`9007199254740991`）以内，JS 端可直接用 `Number` 接收和比较，无精度丢失。
- 若通过 gRPC（如 `@grpc/proto-loader`）接收，建议仍显式设置 `longs: String` 或使用 `Number`，两者都不会丢精度。
