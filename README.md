# Discovery - 分布式服务发现门面库

通用的 Go 语言服务发现门面库，提供统一接口，支持多种注册中心实现。

## 架构

```
discovery.go          # App 实例：Register / Deregister / Discover / Watch / Close
types.go              # 核心接口：Registrar / Discoverer / Watcher / Discovery + ServiceInstance
providers/
├── eureka/eureka.go  # Netflix Eureka 实现
├── nacos/nacos.go    # Alibaba Nacos 实现
└── etcd/etcd.go      # Etcd 实现
```

架构风格：门面接口 + 多 Provider 实现 + 实例化 App。

## 快速开始

### 安装

```bash
go get github.com/bufgot/discovery
```

### 使用示例

```go
package main

import (
    "log"
    "os"
    "os/signal"

    "github.com/bufgot/discovery"
    "github.com/bufgot/discovery/providers/etcd"
)

func main() {
    // 1. 创建 Provider
    p, err := etcd.New(etcd.Config{
        Endpoints: []string{"localhost:2379"},
        Prefix:    "/services/",
    })
    if err != nil {
        log.Fatal(err)
    }

    // 2. 创建 Discovery App 实例
    app := discovery.New(p)

    // 3. 注册服务实例
    instance := &discovery.ServiceInstance{
        ID:     "order-svc-1",
        Name:   "order-service",
        IP:     "10.0.0.1",
        Port:   8080,
        Status: discovery.StatusUp,
    }
    if err := app.Register(instance); err != nil {
        log.Fatal(err)
    }
    defer app.Deregister(instance)
    defer app.Close()

    // 4. 服务发现
    instances, err := app.Discover("order-service")
    if err != nil {
        log.Fatal(err)
    }
    for _, inst := range instances {
        log.Printf("found: %s at %s:%d", inst.ID, inst.IP, inst.Port)
    }

    // 5. 监听实例变更
    ch, err := app.Watch("order-service")
    if err != nil {
        log.Fatal(err)
    }
    go func() {
        for instances := range ch {
            log.Printf("instances changed: %d instances", len(instances))
        }
    }()

    // 6. 等待退出信号
    quit := make(chan os.Signal, 1)
    signal.Notify(quit, os.Interrupt)
    <-quit
}
```

## 可用 Provider

| Provider | 包路径 | 说明 |
|----------|--------|------|
| Eureka | `providers/eureka` | Netflix Eureka，HTTP REST API，支持心跳续约 |
| Nacos | `providers/nacos` | Alibaba Nacos，HTTP Open API，支持心跳上报 |
| Etcd | `providers/etcd` | Etcd v3，基于 Lease 自动续约 + Watch 实时推送 |

### Eureka 配置示例

```go
p := eureka.New(eureka.Config{
    ServerURL:           "http://localhost:8761/eureka",
    HeartbeatInterval:   30 * time.Second,
    CacheRefreshInterval: 30 * time.Second,
})
```

### Nacos 配置示例

```go
p := nacos.New(nacos.Config{
    ServerAddr:          "127.0.0.1:8848",
    Namespace:           "public",
    Group:               "DEFAULT_GROUP",
    HeartbeatInterval:   5 * time.Second,
    CacheRefreshInterval: 10 * time.Second,
})
```

### Etcd 配置示例

```go
p, err := etcd.New(etcd.Config{
    Endpoints:   []string{"localhost:2379"},
    Prefix:      "/services/",
    DialTimeout: 5 * time.Second,
    TTL:         10,
})
```

## 核心接口

### ServiceInstance

| 字段 | 类型 | 说明 |
|------|------|------|
| ID | string | 实例唯一标识 |
| Name | string | 服务名 |
| IP | string | 主机地址 |
| Port | int | 监听端口 |
| Metadata | map[string]string | 扩展元数据 |
| Status | string | 健康状态：UP/DOWN/STARTING/OUT_OF_SERVICE |
| TTL | time.Duration | 租约有效期（<=0 不启用心跳） |

### Discovery 接口

```go
type Discovery interface {
    Registrar
    Discoverer
    Watcher
    Name() string
}
```

- **Registrar**: `Register(instance) error` / `Deregister(instance) error` — 服务注册与注销
- **Discoverer**: `Discover(serviceName) ([]*ServiceInstance, error)` — 按服务名获取实例列表，支持本地缓存
- **Watcher**: `Watch(serviceName) (<-chan []*ServiceInstance, error)` — 实时监听实例变更

## 与 config 项目集成

discovery 项目与 [config](https://github.com/bufgot/config) 项目深度集成，业务方只需在配置结构体中嵌入 `DiscoveryConfig`，从配置中心加载后调用 `AutoRegister` 即可自动完成服务注册、心跳续约和优雅停机注销。

### 集成架构

```
config 项目                          discovery 项目
┌─────────────────┐                 ┌──────────────────────┐
│ App              │                 │ DiscoveryConfig      │
│  LoadLocal()     │ ─── 加载配置 ──→ │  Type / Endpoints    │
│  UseRemote()     │                 │  ServiceName / IP    │
│  Get()           │                 │  HeartbeatInterval   │
└─────────────────┘                 └──────────┬───────────┘
                                               │
                                     AutoRegister(cfg)
                                               │
                                    ┌──────────▼───────────┐
                                    │ 根据 Type 创建 Provider │
                                    │ Register + 心跳协程    │
                                    │ 返回 shutdown 函数     │
                                    └──────────────────────┘
```

### 业务方使用步骤

**第 1 步：在业务配置中嵌入 DiscoveryConfig**

```go
package main

type AppConfig struct {
    Server   ServerConfig            `mapstructure:"server"`
    Database DatabaseConfig          `mapstructure:"database"`

    // 嵌入服务发现配置
    Discovery discovery.DiscoveryConfig `mapstructure:"discovery"`
}
```

**第 2 步：在本地配置文件中声明注册中心信息**

`local/app-prod.yml`：

```yaml
server:
  port: 8080

discovery:
  type: etcd                      # 注册中心类型：eureka / nacos / etcd
  endpoints:
    - "etcd-1.prod.internal:2379"
    - "etcd-2.prod.internal:2379"
    - "etcd-3.prod.internal:2379"
  prefix: "/services/"
  heartbeat_interval: 30s         # 心跳间隔
  enabled: true                   # 启用自动注册
  service_name: "order-service"   # 服务名
  ip: "10.0.1.100"                # 本机 IP
  port: 8080                      # 监听端口
  metadata:
    version: "1.2.0"
    region: "cn-east"
```

**第 3 步：启动时调用 AutoRegister，结束时调用 shutdown**

```go
package main

import (
    "log"
    "os"
    "os/signal"

    "github.com/bufgot/config"
    "github.com/bufgot/discovery"
)

func main() {
    // --- 配置加载 ---
    appCfg := config.New()
    var myCfg AppConfig
    if err := appCfg.LoadLocal(&myCfg); err != nil {
        log.Fatal(err)
    }

    // 如果配置中有远程配置中心信息，也可启用远程配置
    // appCfg.UseRemote(apollo.New(...))

    // --- 服务注册 ---
    discApp, shutdown, err := discovery.AutoRegister(&myCfg.Discovery)
    if err != nil {
        log.Fatalf("auto-register failed: %v", err)
    }
    defer shutdown() // 优雅停机：Deregister + Close

    // --- 启动业务服务 ---
    // svr := startGRPCServer() ...

    // --- 服务发现（调用下游） ---
    instances, _ := discApp.Discover("payment-service")
    log.Printf("found %d payment-service instances", len(instances))

    // --- 监听变更 ---
    ch, _ := discApp.Watch("payment-service")
    go func() {
        for instances := range ch {
            log.Printf("payment-service changed: %d instances", len(instances))
        }
    }()

    // --- 等待退出信号 ---
    quit := make(chan os.Signal, 1)
    signal.Notify(quit, os.Interrupt, os.Kill)
    <-quit
    log.Println("shutting down...")
    // defer shutdown() 在这里执行
}
```

### AutoRegister 工作流程

1. **读取 DiscoveryConfig**：检查 `Enabled`，若为 false 则跳过注册，App 返回 nil
2. **创建 Provider**：根据 `Type` 自动选择对应的注册中心实现
   - `eureka` → `providers/eureka`
   - `nacos` → `providers/nacos`
   - `etcd` → `providers/etcd`
3. **注册服务实例**：调用 `Register`，将 `ServiceInstance` 注册到注册中心
4. **启动心跳**：设置 `TTL = HeartbeatInterval * 2`，各 Provider 自动启动心跳协程持续续约
5. **返回 shutdown 函数**：业务方在 `defer` 中调用，依次执行 `Deregister`（从注册中心移除）和 `Close`（释放连接和资源）

### 各 Provider 的心跳机制

| Provider | 心跳机制 | 说明 |
|----------|---------|------|
| Eureka | 定时 PUT 请求 `HeartbeatInterval` 间隔 | Nacos 风格 URL 参数，404 时自动重注册 |
| Nacos | 定时 PUT `/nacos/v1/ns/instance/beat` | URL Query 参数构造心跳，异常时自动重试 |
| Etcd | 原生 Lease + KeepAlive 自动续约 | 无需手动心跳，断开后租约自动过期 |

### DiscoveryConfig 字段说明

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `type` | string | 是 | 注册中心类型：`eureka` / `nacos` / `etcd` |
| `endpoints` | []string | 条件 | 注册中心地址列表（etcd/nacos 必填） |
| `server_url` | string | 条件 | Eureka 服务端 URL（eureka 必填） |
| `namespace` | string | 否 | 命名空间（nacos 使用） |
| `group` | string | 否 | 服务分组（nacos 使用，默认 DEFAULT_GROUP） |
| `prefix` | string | 否 | Etcd key 前缀（默认 /services/） |
| `heartbeat_interval` | duration | 否 | 心跳间隔，默认 30s |
| `enabled` | bool | 是 | 是否启用自动注册 |
| `service_name` | string | 是 | 服务名称 |
| `instance_id` | string | 否 | 实例 ID（默认 IP:Port） |
| `ip` | string | 是 | 本机 IP 地址 |
| `port` | int | 是 | 监听端口 |
| `metadata` | map[string]string | 否 | 扩展元数据（版本、区域等） |

## 设计决策

1. **门面模式**：统一 `Discovery` 接口，新增注册中心只需实现接口即可接入
2. **Provider 自管理**：每个 Provider 自行管理连接、缓存、心跳/租约、Watch 等内部状态
3. **App 实例化**：通过 `New(provider)` 创建 App，封装并发安全和生命周期管理
4. **Channel Watch**：变更通知通过 Go Channel 推送，与 config 项目的 Watch 模式一致
5. **AutoRegister 一键集成**：业务方只需在配置中声明注册中心信息，`AutoRegister` 自动完成 Provider 选择、注册、心跳启动和 shutdown 封装

## Test Coverage

Overall module: **80%+**

## Security

| Vulnerability | Status |
|---|---|
| grpc | Fixed |
| quic-go | Fixed |
| crypto/tls | Pending Go 1.26.5 |
