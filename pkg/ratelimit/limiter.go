package ratelimit

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type DefaultLimiter struct {
	store Store
}

func NewLimiter(store Store) *DefaultLimiter {
	return &DefaultLimiter{store: store}
}

func (l *DefaultLimiter) Allow(ctx context.Context, req Request) (Decision, error) {
	if err := ValidateRequest(req); err != nil {
		return Decision{}, err
	}

	for _, dim := range req.Policy.RequireDimensions {
		if req.Identity.ValueFor(dim) == "" {
			return Decision{
				Allowed:    false,
				RetryAfter: 0,
				Reason:     "rate limit subject missing required dimension",
				Key:        BuildKey(req.Scope, req.Subject, dim, "missing"),
			}, nil
		}
	}

	hits := make([]HitRequest, 0, len(req.Policy.Rules))
	for _, rule := range req.Policy.Rules {
		value := req.Identity.ValueFor(rule.Dimension)
		if value == "" {
			continue
		}

		baseKey := BuildKey(req.Scope, req.Subject, rule.Dimension, value)
		key := BuildWindowKey(baseKey, rule.Window)

		hits = append(hits, HitRequest{Key: key, Window: rule.Window, Limit: rule.Limit, Burst: effectiveBurst(rule)})
	}

	if store, ok := l.store.(BatchStore); ok {
		allowed, retryAfter, key, err := store.HitMany(ctx, hits)
		if err != nil {
			if req.Policy.Critical {
				if retryAfter <= 0 && len(hits) > 0 {
					retryAfter = hits[0].Window
				}
				return Decision{
					Allowed:    false,
					RetryAfter: retryAfter,
					Reason:     "rate limit storage unavailable",
					Key:        key,
				}, nil
			}

			return Decision{Allowed: true}, nil
		}
		if !allowed {
			return Decision{
				Allowed:    false,
				RetryAfter: retryAfter,
				Reason:     "rate limit exceeded",
				Key:        key,
			}, nil
		}
		return Decision{Allowed: true}, nil
	}

	for _, hit := range hits {
		allowed, retryAfter, err := l.store.Hit(ctx, hit.Key, hit.Window, hit.Limit, hit.Burst)
		if err != nil {
			if req.Policy.Critical {
				return Decision{Allowed: false, RetryAfter: hit.Window, Reason: "rate limit storage unavailable", Key: hit.Key}, nil
			}
			continue
		}
		if !allowed {
			return Decision{Allowed: false, RetryAfter: retryAfter, Reason: "rate limit exceeded", Key: hit.Key}, nil
		}
	}

	return Decision{Allowed: true}, nil
}

func ValidateRequest(req Request) error {
	if req.Scope == "" || req.Subject == "" {
		return fmt.Errorf("%w: scope and subject are required", ErrInvalidPolicy)
	}
	for _, rule := range req.Policy.Rules {
		if rule.Dimension == "" || rule.Window <= 0 || rule.Limit <= 0 || rule.Burst < 0 {
			return fmt.Errorf("%w: rule requires dimension, positive window and limit, and a non-negative burst", ErrInvalidPolicy)
		}
	}
	return nil
}

// effectiveBurst treats zero as no additional burst capacity. The bucket may
// therefore hold one full window's limit, which is the conventional token
// bucket representation of a steady long-window limit.
func effectiveBurst(rule Rule) int64 {
	if rule.Burst == 0 {
		return rule.Limit
	}
	return rule.Burst
}

func BuildKey(scope, subject string, dim Dimension, value string) string {
	// The hash tag keeps every bucket participating in one policy decision in
	// one Redis Cluster slot, allowing RedisStore.HitMany to stay atomic.
	return fmt.Sprintf("rl:{%s:%s}:%s:%s", scope, subject, dim, value)
}

func BuildWindowKey(baseKey string, window time.Duration) string {
	label := strings.NewReplacer("µ", "u").Replace(window.String())
	return fmt.Sprintf("%s:w:%s", baseKey, label)
}
