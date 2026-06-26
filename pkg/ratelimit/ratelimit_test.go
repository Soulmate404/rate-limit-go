package ratelimit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSubject_ValueFor(t *testing.T) {
	subj := Subject{
		Actor:       Actor{Type: "student", ID: "STU_001"},
		IPHash:      "hash_10.0.0.1",
		Fingerprint: "fp_001",
		SessionID:   "sess_001",
	}

	tests := []struct {
		dim  Dimension
		want string
	}{
		{DimensionActor, "student:STU_001"},
		{DimensionIPHash, "hash_10.0.0.1"},
		{DimensionFingerprint, "fp_001"},
		{DimensionSession, "sess_001"},
		{DimensionGlobal, "global"},
		{Dimension("unknown"), ""},
	}

	for _, tt := range tests {
		got := subj.ValueFor(tt.dim)
		if got != tt.want {
			t.Errorf("ValueFor(%q) = %q, want %q", tt.dim, got, tt.want)
		}
	}
}

func TestSubject_ValueFor_EmptyActor(t *testing.T) {
	subj := Subject{}
	if got := subj.ValueFor(DimensionActor); got != "" {
		t.Errorf("empty actor should return empty string, got %q", got)
	}
}

func TestBuildKey(t *testing.T) {
	got := BuildKey("tracking", "event", DimensionIPHash, "hash_1.2.3.4")
	want := "rl:{tracking:event}:ip_hash:hash_1.2.3.4"
	if got != want {
		t.Errorf("BuildKey() = %q, want %q", got, want)
	}
}

func TestDefaultLimiter_Allow_ZeroBurstUsesLimitCapacity(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())
	req := Request{
		Scope: "ai", Subject: "chat",
		Identity: Subject{Actor: Actor{Type: "user", ID: "1"}},
		Policy:   Policy{Rules: []Rule{{Dimension: DimensionActor, Window: time.Hour, Limit: 2, Burst: 0}}},
	}
	for i := 0; i < 2; i++ {
		decision, err := limiter.Allow(context.Background(), req)
		if err != nil || !decision.Allowed {
			t.Fatalf("request %d should be allowed: decision=%+v err=%v", i, decision, err)
		}
	}
	decision, err := limiter.Allow(context.Background(), req)
	if err != nil || decision.Allowed {
		t.Fatalf("third request should be limited: decision=%+v err=%v", decision, err)
	}
}

func TestDefaultLimiter_Allow_BatchRejectDoesNotConsumeOtherDimension(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())
	policy := Policy{Rules: []Rule{
		{Dimension: DimensionIPHash, Window: time.Hour, Limit: 1, Burst: 1},
		{Dimension: DimensionFingerprint, Window: time.Hour, Limit: 1, Burst: 1},
	}}
	first := Request{Scope: "tool", Subject: "run", Identity: Subject{IPHash: "ip-a", Fingerprint: "fp"}, Policy: policy}
	if decision, err := limiter.Allow(context.Background(), first); err != nil || !decision.Allowed {
		t.Fatalf("first request should pass: decision=%+v err=%v", decision, err)
	}
	blocked := Request{Scope: "tool", Subject: "run", Identity: Subject{IPHash: "ip-b", Fingerprint: "fp"}, Policy: policy}
	if decision, err := limiter.Allow(context.Background(), blocked); err != nil || decision.Allowed {
		t.Fatalf("fingerprint should reject: decision=%+v err=%v", decision, err)
	}
	onlyIP := Request{Scope: "tool", Subject: "run", Identity: Subject{IPHash: "ip-b"}, Policy: Policy{Rules: policy.Rules[:1]}}
	if decision, err := limiter.Allow(context.Background(), onlyIP); err != nil || !decision.Allowed {
		t.Fatalf("rejected request must not consume IP bucket: decision=%+v err=%v", decision, err)
	}
}

func TestBuildWindowKey(t *testing.T) {
	got := BuildWindowKey("rl:ai:chat:id:guest:gst_001", time.Minute)
	want := "rl:ai:chat:id:guest:gst_001:w:1m0s"
	if got != want {
		t.Fatalf("BuildWindowKey() = %q, want %q", got, want)
	}
}

func TestLocalStore_Hit_AllowBurst(t *testing.T) {
	ctx := context.Background()
	store := NewLocalStore()
	window := time.Second
	limit := int64(10)
	burst := int64(20)

	for i := int64(0); i < burst; i++ {
		allowed, _, err := store.Hit(ctx, "test_key", window, limit, burst)
		if err != nil {
			t.Fatalf("Hit() at %d: unexpected error: %v", i, err)
		}
		if !allowed {
			t.Fatalf("Hit() at %d: expected allowed=true within burst", i)
		}
	}

	allowed, retryAfter, err := store.Hit(ctx, "test_key", window, limit, burst)
	if err != nil {
		t.Fatalf("Hit() after burst: unexpected error: %v", err)
	}
	if allowed {
		t.Fatal("Hit() after burst: expected allowed=false")
	}
	if retryAfter <= 0 {
		t.Fatalf("Hit() after burst: retryAfter should be positive, got %v", retryAfter)
	}
}

func TestLocalStore_Hit_Refill(t *testing.T) {
	ctx := context.Background()
	store := NewLocalStore()
	window := 100 * time.Millisecond
	limit := int64(10)
	burst := int64(5)
	key := "refill_key"

	for i := int64(0); i < burst; i++ {
		allowed, _, _ := store.Hit(ctx, key, window, limit, burst)
		if !allowed {
			t.Fatalf("Hit() at %d: expected allowed=true", i)
		}
	}

	allowed, _, _ := store.Hit(ctx, key, window, limit, burst)
	if allowed {
		t.Fatal("expected blocked after burst exhausted")
	}

	time.Sleep(window + 50*time.Millisecond)

	allowed, _, err := store.Hit(ctx, key, window, limit, burst)
	if err != nil {
		t.Fatalf("Hit() after refill: unexpected error: %v", err)
	}
	if !allowed {
		t.Fatal("expected allowed after window refill")
	}
}

func TestLocalStore_Hit_DifferentKeys(t *testing.T) {
	ctx := context.Background()
	store := NewLocalStore()
	window := time.Second
	limit := int64(1)
	burst := int64(1)

	allowed, _, err := store.Hit(ctx, "key_a", window, limit, burst)
	if err != nil || !allowed {
		t.Fatal("key_a first hit should be allowed")
	}

	allowed, _, err = store.Hit(ctx, "key_b", window, limit, burst)
	if err != nil || !allowed {
		t.Fatal("key_b first hit should be allowed (independent)")
	}
}

type faultyStore struct{}

func (s *faultyStore) Hit(_ context.Context, _ string, _ time.Duration, _ int64, _ int64) (bool, time.Duration, error) {
	return false, 0, errors.New("store down")
}

func TestDefaultLimiter_Allow_CriticalFailClosed(t *testing.T) {
	limiter := NewLimiter(&faultyStore{})

	req := Request{
		Scope:   "auth",
		Subject: "login",
		Identity: Subject{
			IPHash: "hash_10.0.0.1",
		},
		Policy: Policy{
			Rules:    []Rule{{Dimension: DimensionIPHash, Window: time.Second, Limit: 10, Burst: 5}},
			Critical: true,
		},
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decision.Allowed {
		t.Fatal("critical policy with store error should fail closed")
	}
}

func TestDefaultLimiter_Allow_NonCriticalFailOpen(t *testing.T) {
	limiter := NewLimiter(&faultyStore{})

	req := Request{
		Scope:   "tracking",
		Subject: "event",
		Identity: Subject{
			IPHash: "hash_10.0.0.1",
		},
		Policy: Policy{
			Rules:    []Rule{{Dimension: DimensionIPHash, Window: time.Second, Limit: 60, Burst: 20}},
			Critical: false,
		},
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !decision.Allowed {
		t.Fatal("non-critical policy with store error should allow through")
	}
}

func TestDefaultLimiter_Allow_SkipsOptionalEmptyDimension(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())

	req := Request{
		Scope:   "tracking",
		Subject: "event",
		Identity: Subject{
			IPHash: "hash_10.0.0.1",
		},
		Policy: Policy{
			Rules: []Rule{
				{Dimension: DimensionFingerprint, Window: time.Second, Limit: 1, Burst: 1},
				{Dimension: DimensionIPHash, Window: time.Second, Limit: 1, Burst: 1},
			},
			Critical: false,
		},
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !decision.Allowed {
		t.Fatal("should be allowed (fingerprint is empty and optional, skips)")
	}
}

func TestDefaultLimiter_Allow_BlocksMissingRequiredDimension(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())

	req := Request{
		Scope:   "ai",
		Subject: "chat",
		Identity: Subject{
			Actor: Actor{Type: "guest", ID: "gst_001"},
		},
		Policy: Policy{
			Rules:             []Rule{{Dimension: DimensionActor, Window: time.Second, Limit: 1, Burst: 1}},
			RequireDimensions: []Dimension{DimensionActor, DimensionFingerprint},
			Critical:          true,
		},
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decision.Allowed {
		t.Fatal("missing required fingerprint should be blocked")
	}
	if !strings.Contains(decision.Reason, "missing required dimension") {
		t.Errorf("reason should mention missing dimension, got: %s", decision.Reason)
	}
}

func TestDefaultLimiter_Allow_MultipleDimensionsBlocked(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())

	req := Request{
		Scope:   "tracking",
		Subject: "event",
		Identity: Subject{
			IPHash:      "hash_10.0.0.2",
			Fingerprint: "fp_002",
		},
		Policy: Policy{
			Rules: []Rule{
				{Dimension: DimensionIPHash, Window: time.Second, Limit: 10, Burst: 10},
				{Dimension: DimensionFingerprint, Window: time.Second, Limit: 1, Burst: 1},
			},
			Critical: false,
		},
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil || !decision.Allowed {
		t.Fatal("first request should be allowed")
	}

	req2 := Request{
		Scope:   "tracking",
		Subject: "event",
		Identity: Subject{
			IPHash:      "hash_10.0.0.3",
			Fingerprint: "fp_002",
		},
		Policy: Policy{
			Rules: []Rule{
				{Dimension: DimensionIPHash, Window: time.Second, Limit: 10, Burst: 10},
				{Dimension: DimensionFingerprint, Window: time.Second, Limit: 1, Burst: 1},
			},
			Critical: false,
		},
	}

	decision, err = limiter.Allow(context.Background(), req2)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Allowed {
		t.Fatal("should be blocked (same fingerprint over burst)")
	}
	if !strings.Contains(decision.Reason, "rate limit exceeded") {
		t.Errorf("reason should contain rate limit message, got: %s", decision.Reason)
	}
}

func TestDefaultLimiter_Allow_MultipleWindowsBlocked(t *testing.T) {
	limiter := NewLimiter(NewLocalStore())

	identity := Subject{
		Actor: Actor{Type: "guest", ID: "gst_001"},
	}

	req := Request{
		Scope:    "ai",
		Subject:  "chat",
		Identity: identity,
		Policy: Policy{
			Rules: []Rule{
				{Dimension: DimensionActor, Window: time.Second, Limit: 10, Burst: 10},
				{Dimension: DimensionActor, Window: time.Hour, Limit: 2, Burst: 2},
			},
			Critical: true,
		},
	}

	for i := 0; i < 2; i++ {
		decision, err := limiter.Allow(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if !decision.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}

	decision, err := limiter.Allow(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Allowed {
		t.Fatal("third request should be blocked by hourly window")
	}
	if !strings.Contains(decision.Key, "w:1h0m0s") {
		t.Fatalf("key = %q, want hourly window key", decision.Key)
	}
}

func TestValidateRequest(t *testing.T) {
	req := Request{
		Scope: "auth", Subject: "login",
		Policy: Policy{Rules: []Rule{{
			Dimension: DimensionIPHash, Window: time.Minute, Limit: 10, Burst: 5,
		}}},
	}
	if err := ValidateRequest(req); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	req.Policy.Rules[0].Window = 0
	if _, err := NewLimiter(NewLocalStore()).Allow(context.Background(), req); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("invalid rule error = %v, want ErrInvalidPolicy", err)
	}
}

func TestLocalStore_Hit_RejectsInvalidParameters(t *testing.T) {
	_, _, err := NewLocalStore().Hit(context.Background(), "key", 0, 1, 1)
	if !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("invalid parameters error = %v, want ErrInvalidPolicy", err)
	}
}
