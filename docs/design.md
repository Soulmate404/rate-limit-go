# Rate Limit 设计

## 定位

`rate-limit-go` 只负责“速率限制”：限制某个主体在短时间窗口内的请求速度，例如每分钟 30 次、允许 burst 10 次。

它适合放在服务入口层：

- HTTP middleware
- gRPC interceptor
- API gateway hook
- queue consumer wrapper

它不处理 token、图片张数、金额、套餐额度等固定周期用量限制。这类能力由 `quota-control-go` 负责。

## 核心语义

Rate limit 关注“速度”，额度会随时间窗口恢复。

核心字段：

- `Scope`：业务域，例如 `auth`、`tracking`、`tool`、`admin`。
- `Subject`：具体对象，例如 `login`、`translate`、`id_photo`。
- `Dimension`：限流维度，例如 actor、IP、fingerprint、session、global。
- `Window`：时间窗口。
- `Limit`：窗口内允许次数。
- `Burst`：短时突发容量。

## 调用方式

调用方在入口层构造请求并调用 `Limiter.Allow`：

```go
decision, err := limiter.Allow(ctx, ratelimit.Request{
    Scope:   "tool",
    Subject: "translate",
    Identity: ratelimit.Subject{
        Actor:       ratelimit.Actor{Type: "guest", ID: "guest_123"},
        IPHash:      "ip_hash",
        Fingerprint: "fp",
    },
    Policy: policy,
})
```

HTTP、gRPC 等框架适配器应该放在 adapter 包中，核心库不直接依赖框架。

## 与 Quota 的边界

Rate limit 不提供 reservation、commit、cancel 语义，也不支持成本或 token 结算。

如果一次业务调用需要先预留用量，调用第三方 API 后再提交实际消耗，应使用 `quota-control-go`。

## 配置来源

库不读取数据库、配置中心或 YAML。业务服务负责读取配置并转换成 `Policy`。

这样 backend、tool service 和未来服务可以使用不同配置来源，同时复用同一限流实现。

## 日志

核心库默认不依赖 zap 或业务日志封装。调用方根据 `Decision` 和 `error` 记录日志。

后续如果需要库内诊断日志，只通过极小 logger interface 注入，不反向依赖业务服务。

## Redis Key

新服务建议使用统一 key 形态：

```text
rl:{scope}:{subject}:{dimension}:{dimension_value}:w:{window}
```

其中 `{scope:subject}` 是 Redis Cluster hash tag；同一策略中的多维 bucket 因而可在一个 Lua 脚本中原子判断和扣减。`Burst: 0` 表示不增加额外突发容量，实际 bucket 容量为 `Limit`。

迁移现有 backend 时，第一阶段应保留原 key 行为，避免线上计数突然重置。
