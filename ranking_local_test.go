package main

import (
	"testing"
	"time"
)

func TestLocalRankingSnapshot(t *testing.T) {
	var local LocalRankingSnapshot
	now := time.Unix(3600, 0)
	if _, ok := local.Load(now); ok {
		t.Fatal("cold cache must miss")
	}
	newer := RankingSnapshot{GeneratedAt: now, Items: []RankedArticle{}}
	local.Remember(newer)
	local.Remember(RankingSnapshot{GeneratedAt: now.Add(-time.Second), Items: []RankedArticle{{ArticleID: 42}}})
	if got, ok := local.Load(now.Add(rankingMaxStaleAge)); !ok || !got.GeneratedAt.Equal(now) || got.Items == nil || len(got.Items) != 0 {
		t.Fatal("empty recent snapshot should survive and ignore a late older response")
	}
	if _, ok := local.Load(now.Add(rankingMaxStaleAge + time.Nanosecond)); ok {
		t.Fatal("fallback must expire based on original generated_at")
	}
	if _, ok := local.Load(now.Add(-time.Second)); ok {
		t.Fatal("future snapshot timestamp must not qualify for stale fallback")
	}
	t.Log("cold miss; older response ignored; empty snapshot valid; age and future timestamp checked")
}
