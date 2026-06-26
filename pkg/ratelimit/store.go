package ratelimit

import (
	"context"
	"time"
)

type Store interface {
	Hit(ctx context.Context, key string, window time.Duration, limit int64, burst int64) (allowed bool, retryAfter time.Duration, err error)
}

// HitRequest is one bucket mutation in a rate-limit decision.
type HitRequest struct {
	Key    string
	Window time.Duration
	Limit  int64
	Burst  int64
}

// BatchStore is implemented by stores that can consume several buckets as one
// all-or-nothing decision. Limiter uses it when available so a rejected
// secondary dimension does not consume an earlier dimension's token.
type BatchStore interface {
	HitMany(ctx context.Context, requests []HitRequest) (allowed bool, retryAfter time.Duration, rejectedKey string, err error)
}
