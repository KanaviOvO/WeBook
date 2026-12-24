package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"webook-rebuild/api/interactivev1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	interactionTimeout   = 100 * time.Millisecond
	interactionThreshold = 3
	interactionCooldown  = 2 * time.Second
)

var errInteractionCircuitOpen = errors.New("interaction query circuit open")

type interactionOutcome uint8

const (
	interactionIgnored interactionOutcome = iota
	interactionHealthy
	interactionFailed
)

// interactionBreaker 由 BFF 中的 handler 复用，只保护互动读 RPC。
type interactionBreaker struct {
	mu         sync.Mutex
	generation uint64
	failures   int
	openUntil  time.Time
	probing    bool
}

func (b *interactionBreaker) allow(now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.openUntil.IsZero() {
		if b.probing || now.Before(b.openUntil) {
			return 0, false
		}
		b.probing = true
	}
	return b.generation, true
}

func (b *interactionBreaker) finish(generation uint64, result interactionOutcome, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}
	if b.probing {
		b.probing = false
		b.generation++
		switch result {
		case interactionHealthy:
			b.openUntil = time.Time{}
			b.failures = 0
		case interactionFailed:
			b.openUntil = now.Add(interactionCooldown)
		}
		return
	}

	switch result {
	case interactionHealthy:
		b.failures = 0
	case interactionFailed:
		b.failures++
		if b.failures >= interactionThreshold {
			b.openUntil = now.Add(interactionCooldown)
			b.generation++
		}
	}
}

func (h *ArticleHandler) queryInteraction(parent context.Context, articleID, uid int64) (*interactivev1.GetResponse, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	generation, allowed := h.breaker.allow(time.Now())
	if !allowed {
		return nil, errInteractionCircuitOpen
	}

	// 即使 RPC 调用 panic，半开探测名额也要归还；panic 继续向上传递。
	outcome := interactionIgnored
	defer func() { h.breaker.finish(generation, outcome, time.Now()) }()

	ctx, cancel := context.WithTimeout(parent, interactionTimeout)
	defer cancel()
	resp, err := h.intrSvc.Get(ctx, &interactivev1.GetRequest{ArticleId: articleID, Uid: uid})

	if parent.Err() == nil {
		switch status.Code(err) {
		case codes.OK:
			outcome = interactionHealthy
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
			outcome = interactionFailed
		}
	}
	return resp, err
}
