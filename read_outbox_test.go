package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"webook-rebuild/api/articlev1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fixedArticleRepo struct {
	err error
}

func (r fixedArticleRepo) GetPubById(_ context.Context, id int64) (Article, error) {
	return Article{ID: id, Title: "sample"}, r.err
}

type testReadQueue struct {
	events []ReadEvent
	err    error
}

func (q *testReadQueue) Enqueue(_ context.Context, event ReadEvent) error {
	q.events = append(q.events, event)
	return q.err
}

func TestArticleDurableReadContract(t *testing.T) {
	ctx := context.Background()
	req := &articlev1.GetPubByIdRequest{Aid: 42, Uid: 7}
	q := &testReadQueue{}
	rpc := &ArticleRPCServer{svc: NewArticleService(fixedArticleRepo{}, q)}
	for i := 0; i < 2; i++ {
		resp, err := rpc.GetPubById(ctx, req)
		if err != nil || resp.GetArticle().GetId() != 42 {
			t.Fatalf("response=%v err=%v", resp, err)
		}
	}
	if len(q.events) != 2 || q.events[0].EventID == q.events[1].EventID {
		t.Fatalf("two independent reads must receive distinct IDs: %+v", q.events)
	}
	for _, e := range q.events {
		if len(e.EventID) != 32 || e.ArticleID != 42 || e.UID != 7 {
			t.Fatalf("bad event: %+v", e)
		}
	}

	q.err = errors.New("storage offline")
	if resp, err := rpc.GetPubById(ctx, req); resp != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("lost write reported as a success: %v, %v", resp, err)
	}
	missing := NewArticleService(fixedArticleRepo{err: ErrArticleNotFound}, q)
	if _, err := missing.GetPubById(ctx, 43, 7); !errors.Is(err, ErrArticleNotFound) || len(q.events) != 3 {
		t.Fatal("missing article must not enqueue a read")
	}
	if _, err := rpc.svc.GetPubById(ctx, 42, 0); err != nil || len(q.events) != 3 {
		t.Fatal("anonymous read changed the existing event policy")
	}
	if _, err := NewArticleService(fixedArticleRepo{}, nil).GetPubById(ctx, 42, 7); err != nil {
		t.Fatal("explicitly disabled tracking should not require an outbox")
	}
}

func TestReadRetryDelay(t *testing.T) {
	for attempt, seconds := range map[int64]int64{1: 1, 2: 2, 3: 4, 4: 8, 5: 16, 6: 30, 1000: 30} {
		if got := readRetryDelay(attempt); got != time.Duration(seconds)*time.Second {
			t.Fatalf("attempt=%d delay=%s", attempt, got)
		}
	}
}

// 只在 Verify-Outbox.ps1 建立的空白实验库运行；不依赖真实时间等待租约。
func TestRealOutboxRetryAndLease(t *testing.T) {
	if os.Getenv("WEBOOK_OUTBOX_LAB") != "1" {
		t.Skip("use lesson22-evidence/Verify-Outbox.ps1")
	}
	db, err := openMySQL(os.Getenv("WEBOOK_MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	q := &readOutbox{db: db}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM read_event_outbox").Scan(&count); err != nil || count != 0 {
		t.Fatalf("expected empty test outbox, count=%d err=%v", count, err)
	}
	event, err := NewReadEvent(42, 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, event); err != nil {
		t.Fatal(err)
	}
	retryNow := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, "UPDATE read_event_outbox SET next_attempt_at=CURRENT_TIMESTAMP(6) WHERE event_id=?", event.EventID); err != nil {
			t.Fatal(err)
		}
	}
	offline := errors.New("simulated send failed")
	found, err := q.relayOne(ctx, func(got ReadEvent) error {
		if got != event {
			t.Fatalf("sender received wrong event: %+v", got)
		}
		return offline
	})
	if !found || !errors.Is(err, offline) {
		t.Fatalf("send failure lost: found=%v err=%v", found, err)
	}
	var firstAttempt int
	var delayed bool
	err = db.QueryRowContext(ctx, `SELECT attempts, next_attempt_at > created_at
		FROM read_event_outbox WHERE event_id=?`, event.EventID).Scan(&firstAttempt, &delayed)
	if err != nil || firstAttempt != 1 || !delayed {
		t.Fatalf("missing persisted backoff: %d %v %v", firstAttempt, delayed, err)
	}
	retryNow()
	d, err := q.claim(ctx)
	if err != nil || d.ReadEvent != event || d.attempt != 2 {
		t.Fatalf("retry: %+v err=%v", d, err)
	}
	other := &readOutbox{db: db}
	if _, err := other.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("another worker claimed a live lease: %v", err)
	}

	// 原 worker 的 Kafka ACK 迟到，不能删掉新 worker 已领取的记录。
	retryNow()
	newer, err := other.claim(ctx)
	if err != nil || newer.attempt != 3 || newer.ReadEvent != event {
		t.Fatalf("lease not recovered: %+v err=%v", newer, err)
	}
	if err := q.settle(ctx, d, true); err == nil {
		t.Fatal("stale ACK removed a newer delivery")
	}
	if err := other.settle(ctx, newer, true); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM read_event_outbox").Scan(&count); err != nil || count != 0 {
		t.Fatalf("ACK not applied: count=%d err=%v", count, err)
	}
	t.Log("LEASE_OK failed_send_retained=true active_lease_exclusive=true old_ack_rejected=true stable_event_id=true outbox=0")
}
