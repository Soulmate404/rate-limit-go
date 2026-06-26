# rate-limit-go 实现文档

## 架构

```
调用方 (HTTP/gRPC middleware)
    │
    ▼
Limiter.Allow(Request) ──► Decision
    │
    ▼
Store.Hit(key, window, limit, burst)
    │
    ├── RedisStore ──► Redis (Lua 令牌桶)
    └── LocalStore ──► 内存 map + sync.RWMutex
```

两个核心抽象：
- **Limiter** — 策略引擎，遍历 Rule，处理 fail-open/fail-closed
- **Store** — 存储后端，只关心「给定 key 和窗口参数，这次是否放行」

库本身不依赖任何框架（zap / Gin / logctx），调用方自行处理日志和适配。

## 类型

```go
// 一次限流请求
type Request struct {
    Scope    string    // 业务域，如 "auth" / "tool"
    Subject  string    // 具体对象，如 "login" / "translate"
    Identity Subject   // 请求主体
    Policy   Policy    // 限流策略
}

// 请求主体，按维度取值
type Subject struct {
    Actor       Actor   // actor:student:STU_001
    IPHash      string  // ip_hash
    Fingerprint string  // fingerprint
    SessionID   string  // session
}

// 限流策略
type Policy struct {
    Rules             []Rule       // 检查规则列表
    RequireDimensions []Dimension  // 必填维度（缺失直接拒绝）
    Critical          bool         // 存储故障时：true=fail-closed, false=fail-open
}

// 单条规则
type Rule struct {
    Dimension Dimension       // actor / ip_hash / fingerprint / session / global
    Window    time.Duration   // 时间窗口
    Limit     int64           // 窗口内允许次数
    Burst     int64           // 突发容量
}
```

## Store 接口

```go
type Store interface {
    Hit(ctx context.Context, key string, window time.Duration,
        limit int64, burst int64) (allowed bool, retryAfter time.Duration, err error)
}
```

### LocalStore

- 基于 `map[string]*bucket` + `sync.RWMutex`
- 后台 goroutine 每分钟清理 10 分钟未使用的桶
- 算法：令牌桶，与 RedisStore 完全一致

### RedisStore

- 单次 `EVAL` 执行 Lua 令牌桶脚本
- Redis Hash 存储 `{tokens, last_ms}`
- `PEXPIRE` 设置为 `2 * window_ms`，自动过期
- 令牌补充速率：`rate = limit / window_sec`
- 令牌耗尽时返回 `retryAfter`（秒）

## 决策流程 (DefaultLimiter.Allow)

```
1. 检查 RequireDimensions → 缺失任一必填维度 → 拒绝
2. 遍历 Policy.Rules
   ├── Identity.ValueFor(dimension) == "" → skip（可选维度）
   ├── store.Hit(key) 失败
   │   ├── Critical=true  → fail-closed（拒绝）
   │   └── Critical=false → fail-open（跳过此规则）
   └── !allowed → 返回 Decision{Allowed: false, RetryAfter, Key}
3. 全部通过 → Decision{Allowed: true}
```

## Redis Key 格式

```
rl:{scope}:{subject}:{dimension}:{value}:w:{window}

示例：
rl:auth:login:ip_hash:hash_a1b2c3:w:1m0s
rl:tool:translate:actor:guest:guest_123:w:24h0m0s
rl:{tracking:event}:fingerprint:fp_xyz:w:1s
```

- `window` 字符串中 `µ` 替换为 `u` 避免 Redis key 异常字符
- 不同 Rule 通过不同 window / dimension / value 自然隔离

## 多窗口支持

同一维度配多条 Rule 即可实现多窗口限流：

```go
Policy{
    Rules: []Rule{
        {Dimension: DimensionActor, Window: time.Minute, Limit: 30, Burst: 10},
        {Dimension: DimensionActor, Window: 24 * time.Hour, Limit: 500, Burst: 50},
    },
}
```

两条 Rule 使用同一个 dimension，但 Redis key 中 window 不同（`w:1m0s` vs `w:24h0m0s`），独立计数。

## 从 backend 迁移

backend 当前实现 (`internal/platform/ratelimit/`) 与本库的差异：

| 项 | backend | rate-limit-go |
|---|---|---|
| Limiter 入参 | `(ctx, policy, subject)` | `(ctx, Request)` |
| 维度常量 | `id` / `ip` / `fingerprint` | `actor` / `ip_hash` / `fingerprint` / `session` / `global` |
| Policy 结构 | `Scope` / `Dimensions` / `Rules[].Windows` | `Rules` 直接平铺 |
| Key 格式 | `rl:{scope}:{dim}:{value}` | `rl:{scope}:{subject}:{dim}:{value}` |
| 日志 | `zap` + `logctx` | 无，调用方自行处理 |
| Limiter 构造 | `NewLimiter(store, logger)` | `NewLimiter(store)` |

迁移时注意：
1. 维度映射：`DimensionID → DimensionActor`, `DimensionIP → DimensionIPHash`
2. Key 多了 `subject` 段，线上切换会导致计数重置（建议先在低峰期切）
3. 移除 `zap.Logger` 依赖，故障时的日志由调用方在拿到 Decision 后自行记录

## 使用示例

```go
store := ratelimit.NewLocalStore()
limiter := ratelimit.NewLimiter(store)

req := ratelimit.Request{
    Scope:   "auth",
    Subject: "login",
    Identity: ratelimit.Subject{
        IPHash: hashIP(clientIP),
    },
    Policy: ratelimit.Policy{
        Rules: []ratelimit.Rule{
            {Dimension: ratelimit.DimensionIPHash, Window: time.Minute, Limit: 20, Burst: 5},
        },
        RequireDimensions: []ratelimit.Dimension{ratelimit.DimensionIPHash},
        Critical:          true,
    },
}

decision, _ := limiter.Allow(ctx, req)
if !decision.Allowed {
    // 设置 Retry-After: decision.RetryAfter
    // 记录日志: decision.Reason, decision.Key
    return ErrRateLimited
}
```

## TTL 策略

- Redis key 使用 `PEXPIRE` 自动过期，过期时间 = `2 * window`
- LocalStore 后台 `reapLoop` 每分钟清理超过 10 分钟未使用的桶
- 无需外部定时任务
