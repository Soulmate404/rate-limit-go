package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

type bucket struct {
	tokens   float64
	lastTime time.Time
}

type LocalStore struct {
	mu   sync.RWMutex
	data map[string]*bucket
}

func NewLocalStore() *LocalStore {
	s := &LocalStore{data: make(map[string]*bucket)}
	go s.reapLoop()
	return s
}

func (s *LocalStore) Hit(ctx context.Context, key string, window time.Duration, limit int64, burst int64) (bool, time.Duration, error) {
	allowed, retryAfter, _, err := s.HitMany(ctx, []HitRequest{{Key: key, Window: window, Limit: limit, Burst: burst}})
	return allowed, retryAfter, err
}

func (s *LocalStore) HitMany(_ context.Context, requests []HitRequest) (bool, time.Duration, string, error) {
	if len(requests) == 0 {
		return true, 0, "", nil
	}
	for _, request := range requests {
		if request.Window <= 0 || request.Limit <= 0 || request.Burst <= 0 {
			return false, 0, request.Key, fmt.Errorf("%w: positive window, limit, and burst are required", ErrInvalidPolicy)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	staged := make(map[string]bucket, len(requests))
	for _, request := range requests {
		b, ok := staged[request.Key]
		if !ok {
			if existing, exists := s.data[request.Key]; exists {
				b = *existing
			} else {
				b = bucket{tokens: float64(request.Burst), lastTime: now}
			}
		}
		rate := float64(request.Limit) / request.Window.Seconds()
		elapsed := now.Sub(b.lastTime).Seconds()
		b.tokens = math.Min(float64(request.Burst), b.tokens+elapsed*rate)
		b.lastTime = now
		if b.tokens < 1 {
			retryAfter := time.Duration(math.Ceil((1-b.tokens)/rate)) * time.Second
			return false, retryAfter, request.Key, nil
		}
		b.tokens--
		staged[request.Key] = b
	}
	for key, b := range staged {
		s.data[key] = new(b)
	}
	return true, 0, "", nil
}

func (s *LocalStore) reapLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		s.mu.Lock()
		now := time.Now()
		for k, b := range s.data {
			if now.Sub(b.lastTime) > 10*time.Minute {
				delete(s.data, k)
			}
		}
		s.mu.Unlock()
	}
}
