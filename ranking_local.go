package main

import (
	"sync"
	"time"
)

const rankingMaxStaleAge = 10 * time.Minute

type LocalRankingSnapshot struct {
	mu       sync.RWMutex
	snapshot RankingSnapshot
}

func (c *LocalRankingSnapshot) Remember(snapshot RankingSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 请求并发返回时，迟到的旧快照不能覆盖已经记住的新快照。
	if snapshot.GeneratedAt.After(c.snapshot.GeneratedAt) {
		c.snapshot = snapshot
	}
}

func (c *LocalRankingSnapshot) Load(now time.Time) (RankingSnapshot, bool) {
	c.mu.RLock()
	snapshot := c.snapshot
	c.mu.RUnlock()

	age := now.Sub(snapshot.GeneratedAt)
	if snapshot.GeneratedAt.IsZero() || age < 0 || age > rankingMaxStaleAge {
		return RankingSnapshot{}, false
	}
	return snapshot, true
}
