package main

import (
	"testing"
	"time"
)

func TestInteractionBreakerTransitions(t *testing.T) {
	var b interactionBreaker
	now := time.Unix(100, 0)

	stale, allowed := b.allow(now)
	if !allowed {
		t.Fatal("zero value must be closed")
	}
	for i := 0; i < interactionThreshold; i++ {
		g, ok := b.allow(now)
		if !ok {
			t.Fatalf("attempt %d should be allowed", i+1)
		}
		b.finish(g, interactionFailed, now)
	}
	b.finish(stale, interactionHealthy, now)
	if _, ok := b.allow(now.Add(time.Second)); ok {
		t.Fatal("stale success must not close an open circuit")
	}

	probeTime := now.Add(interactionCooldown)
	probe, ok := b.allow(probeTime)
	if !ok {
		t.Fatal("expected a probe after cooldown")
	}
	if _, ok := b.allow(probeTime); ok {
		t.Fatal("only one probe may be in flight")
	}
	b.finish(probe, interactionFailed, probeTime)
	if _, ok := b.allow(probeTime.Add(time.Second)); ok {
		t.Fatal("failed probe must reopen the circuit")
	}

	probeTime = probeTime.Add(interactionCooldown)
	probe, ok = b.allow(probeTime)
	if !ok {
		t.Fatal("expected a second probe after cooldown")
	}
	b.finish(probe, interactionHealthy, probeTime)
	if _, ok := b.allow(probeTime); !ok {
		t.Fatal("healthy probe must close the circuit")
	}
	t.Log("stale result ignored; one half-open probe; failure reopens; success closes")
}
