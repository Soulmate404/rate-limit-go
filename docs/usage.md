# rate-limit-go 使用文档

## 安装

```bash
go get github.com/anomalyco/rate-limit-go
```

## 快速开始

```go
package main

import (
    "context"
    "github.com/anomalyco/rate-limit-go/pkg/ratelimit"
)

func main() {
    store := ratelimit.NewLocalStore()
    limiter := ratelimit.NewLimiter(store)

    ctx := context.Background()
    decision, _ := limiter.Allow(ctx, ratelimit.Request{
        Scope:   "api",
        Subject: "global",
        Identity: ratelimit.Subject{
            IPHash: "hash_10.0.0.1",
        },
        Policy: ratelimit.Policy{
            Rules: []ratelimit.Rule{
                {Dimension: ratelimit.DimensionIPHash, Window: time.Minute, Limit: 60, Burst: 10},
            },
        },
    })
    if decision.Allowed {
        // 放行
    }
}
```

## 场景一：HTTP 中间件

```go
func RateLimitMiddleware(limiter ratelimit.Limiter) gin.HandlerFunc {
    return func(c *gin.Context) {
        policy := ratelimit.Policy{
            Rules: []ratelimit.Rule{
                {Dimension: ratelimit.DimensionIPHash, Window: time.Minute, Limit: 60, Burst: 20},
            },
            Critical: false, // 非关键路径，Redis 挂了也放行
        }

        identity := ratelimit.Subject{
            IPHash: hashIP(c.ClientIP()),
        }

        decision, err := limiter.Allow(c.Request.Context(), ratelimit.Request{
            Scope:    "tracking",
            Subject:  "event",
            Identity: identity,
            Policy:   policy,
        })
        if err != nil {
            slog.Error("ratelimit error", "err", err)
            c.Next()
            return
        }
        if !decision.Allowed {
            c.Header("Retry-After", fmt.Sprintf("%.0f", decision.RetryAfter.Seconds()))
            c.Header("X-RateLimit-Key", decision.Key)
            c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
                "code":    "RATE_LIMITED",
                "message": decision.Reason,
            })
            return
        }
        c.Next()
    }
}
```

## 场景二：多维度限流（用户 + IP）

同一策略中配多条 Rule，会**依次检查**，任一命中即拒绝：

```go
policy := ratelimit.Policy{
    Rules: []ratelimit.Rule{
        // 规则 1：按用户 ID，每分钟 30 次，允许 10 次突发
        {Dimension: ratelimit.DimensionActor, Window: time.Minute, Limit: 30, Burst: 10},
        // 规则 2：按 IP，每分钟 60 次，允许 20 次突发（同一 IP 下多用户共享）
        {Dimension: ratelimit.DimensionIPHash, Window: time.Minute, Limit: 60, Burst: 20},
    },
}

identity := ratelimit.Subject{
    Actor:  ratelimit.Actor{Type: "user", ID: "U_001"},
    IPHash: hashIP(clientIP),
}
```

## 场景三：登录接口（必填维度 + fail-closed）

```go
policy := ratelimit.Policy{
    Rules: []ratelimit.Rule{
        {Dimension: ratelimit.DimensionIPHash, Window: time.Minute, Limit: 20, Burst: 5},
    },
    RequireDimensions: []ratelimit.Dimension{ratelimit.DimensionIPHash}, // IP 必填
    Critical:          true, // 存储故障直接拒绝，不冒风险
}

decision, _ := limiter.Allow(ctx, ratelimit.Request{
    Scope:    "auth",
    Subject:  "login",
    Identity: identity,
    Policy:   policy,
})
```

如果 `IPHash` 为空，`Decision.Reason` = `"rate limit subject missing required dimension"`，直接拒绝。

## 场景四：多窗口（秒级 + 小时级）

同一个维度用多条 Rule 表达不同窗口：

```go
policy := ratelimit.Policy{
    Rules: []ratelimit.Rule{
        {Dimension: ratelimit.DimensionActor, Window: time.Second,     Limit: 10, Burst: 5},
        {Dimension: ratelimit.DimensionActor, Window: time.Hour,       Limit: 200, Burst: 0},
        {Dimension: ratelimit.DimensionActor, Window: 24 * time.Hour, Limit: 1000, Burst: 0},
    },
}
```

三条 Rule 生成三个 Redis key，互不影响：
```
rl:ai:chat:actor:user:U_001:w:1s
rl:ai:chat:actor:user:U_001:w:1h0m0s
rl:ai:chat:actor:user:U_001:w:24h0m0s
```

## 场景五：匿名用户（指纹 + Session）

```go
policy := ratelimit.Policy{
    Rules: []ratelimit.Rule{
        {Dimension: ratelimit.DimensionFingerprint, Window: time.Minute, Limit: 10, Burst: 3},
        {Dimension: ratelimit.DimensionSession,     Window: time.Minute, Limit: 10, Burst: 3},
    },
    RequireDimensions: []ratelimit.Dimension{
        ratelimit.DimensionFingerprint,
        ratelimit.DimensionSession,
    },
    Critical: true,
}

identity := ratelimit.Subject{
    Fingerprint: requestFingerprint(c), // 浏览器指纹
    SessionID:   sessionID(c),          // 匿名会话 ID
}
```

## 场景六：Redis 存储

```go
import "github.com/redis/go-redis/v9"

redisClient := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
store := ratelimit.NewRedisStore(redisClient)
limiter := ratelimit.NewLimiter(store)
```

## 场景七：同时接入 Redis（生产）+ 本地（测试）

```go
func NewRateLimiter(redisClient *redis.Client) ratelimit.Limiter {
    var store ratelimit.Store
    if redisClient != nil {
        store = ratelimit.NewRedisStore(redisClient)
    } else {
        store = ratelimit.NewLocalStore()
    }
    return ratelimit.NewLimiter(store)
}
```

## 场景八：gRPC 拦截器

```go
func UnaryRateLimitInterceptor(limiter ratelimit.Limiter) grpc.UnaryServerInterceptor {
    return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
        decision, err := limiter.Allow(ctx, ratelimit.Request{
            Scope:    "grpc",
            Subject:  info.FullMethod,
            Identity: extractIdentity(ctx),
            Policy:   grpcPolicy(info.FullMethod),
        })
        if err != nil {
            return nil, status.Error(codes.Internal, "rate limit error")
        }
        if !decision.Allowed {
            return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded, retry after %v", decision.RetryAfter)
        }
        return handler(ctx, req)
    }
}
```

## 错误处理

```go
decision, err := limiter.Allow(ctx, req)
if err != nil {
    // 库内部不产生 error（Limiter.Allow 始终返回 nil error）
    // error 仅在 Store 实现内部用于诊断
    slog.Error("unexpected limiter error", "err", err)
    return
}

switch {
case decision.Allowed:
    // 放行
case strings.Contains(decision.Reason, "missing required dimension"):
    // 客户端身份信息缺失，返回 400
case strings.Contains(decision.Reason, "storage unavailable"):
    // 存储故障，Critical=true 时触发，返回 503
case strings.Contains(decision.Reason, "rate limit exceeded"):
    // 正常限流，返回 429 + Retry-After header
}
```

## 策略选择指南

| 场景 | Critical | RequireDimensions | 说明 |
|------|----------|-------------------|------|
| 登录/注册 | true | `[ip_hash]` | 防暴力破解，存储故障宁可拒绝 |
| 埋点上报 | false | `[]` | 非关键，存储故障直接放行 |
| AI 对话 | true | `[actor, fingerprint]` | 成本高，严格限流 |
| 管理后台 | true | `[actor, ip_hash]` | 安全性要求高 |
| 公开 API | false | `[ip_hash]` | 可用性优先 |

## Token 用量估算

以 LLM 对话为例，假设平均每次请求 2000 token：

```go
func estimateTokens(messages []Message) int64 {
    return int64(len(messages)) * 2000
}
```

入口层做 rate limit（请求速度），业务层做 quota control（token 总量），各司其职。

## 自定义维度

虽然内置五种维度，但可以扩展：

```go
const DimensionAPIKey ratelimit.Dimension = "api_key"

// 扩展 Subject（组合而非继承）
type ExtendedSubject struct {
    ratelimit.Subject
    APIKey string
}

// 适配 ValueFor
func (s ExtendedSubject) ValueFor(d ratelimit.Dimension) string {
    if d == DimensionAPIKey {
        return s.APIKey
    }
    return s.Subject.ValueFor(d)
}
```

库的 `Dimension` 是 `string` 别名，直接使用自定义字符串即可。
