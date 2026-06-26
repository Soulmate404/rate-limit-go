package ratelimit

import (
	"context"
	"errors"
	"time"
)

var ErrInvalidPolicy = errors.New("invalid rate limit policy")

type Dimension string

const (
	DimensionActor       Dimension = "actor"
	DimensionIPHash      Dimension = "ip_hash"
	DimensionFingerprint Dimension = "fingerprint"
	DimensionSession     Dimension = "session"
	DimensionGlobal      Dimension = "global"
)

type Actor struct {
	Type string
	ID   string
}

type Subject struct {
	Actor       Actor
	IPHash      string
	Fingerprint string
	SessionID   string
}

func (s Subject) ValueFor(d Dimension) string {
	switch d {
	case DimensionActor:
		if s.Actor.Type != "" || s.Actor.ID != "" {
			return s.Actor.Type + ":" + s.Actor.ID
		}
		return ""
	case DimensionIPHash:
		return s.IPHash
	case DimensionFingerprint:
		return s.Fingerprint
	case DimensionSession:
		return s.SessionID
	case DimensionGlobal:
		return "global"
	default:
		return ""
	}
}

type Request struct {
	Scope    string
	Subject  string
	Identity Subject
	Policy   Policy
}

type Policy struct {
	Rules             []Rule
	RequireDimensions []Dimension
	Critical          bool
}

type Rule struct {
	Dimension Dimension
	Window    time.Duration
	Limit     int64
	Burst     int64
}

type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
	Key        string
	Reason     string
}

type Limiter interface {
	Allow(ctx context.Context, req Request) (Decision, error)
}
