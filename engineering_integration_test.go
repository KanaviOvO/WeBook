package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/redis/go-redis/v9"
)

func labMySQL(t *testing.T) *sql.DB {
	t.Helper()
	if os.Getenv("WEBOOK_ENGINEERING_LAB") != "1" {
		t.Skip("run the disposable service lab in lesson19-20-evidence")
	}
	t.Setenv("WEBOOK_MYSQL_MAX_OPEN_CONNS", "4")
	t.Setenv("WEBOOK_MYSQL_MAX_IDLE_CONNS", "2")
	t.Setenv("WEBOOK_MYSQL_CONN_MAX_LIFETIME", "90s")
	t.Setenv("WEBOOK_MYSQL_CONN_MAX_IDLE_TIME", "30s")
	db, err := openMySQL(os.Getenv("WEBOOK_MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if db.Stats().MaxOpenConnections != 4 {
		t.Fatalf("unexpected pool: %+v", db.Stats())
	}
	return db
}

type measuredArticleStore struct {
	ArticleRepository
	calls atomic.Int64
	delay time.Duration
}

func (m *measuredArticleStore) GetPubById(ctx context.Context, id int64) (Article, error) {
	m.calls.Add(1)
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return Article{}, ctx.Err()
		}
	}
	return m.ArticleRepository.GetPubById(ctx, id)
}

func TestRealMySQLPoolAndArticleCache(t *testing.T) {
	db := labMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	held := make([]*sql.Conn, 0, 4)
	for i := 0; i < 4; i++ {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, conn)
		defer conn.Close()
	}
	waitCtx, stop := context.WithTimeout(ctx, 70*time.Millisecond)
	_, err := db.Conn(waitCtx)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || db.Stats().InUse != 4 || db.Stats().WaitCount == 0 {
		t.Fatalf("fifth borrow: %v stats=%+v", err, db.Stats())
	}
	for _, conn := range held {
		conn.Close()
	}
	if db.Stats().Idle != 2 {
		t.Fatalf("expected two idle connections: %+v", db.Stats())
	}
	t.Log("MYSQL_POOL borrowed=4 fifth=deadline_exceeded idle_after_release=2")

	client := redis.NewClient(&redis.Options{
		Addr: os.Getenv("WEBOOK_REDIS_ADDR"), ContextTimeoutEnabled: true, MaxRetries: -1,
	})
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	dbRepo := &measuredArticleStore{ArticleRepository: NewMySQLArticleRepository(db), delay: 150 * time.Millisecond}
	cache := NewCachedArticleRepository(dbRepo, client)
	if err := cache.Invalidate(ctx, 42); err != nil {
		t.Fatal(err)
	}
	const n = 32
	parallel := func(repo ArticleRepository) Article {
		t.Helper()
		type reply struct {
			article Article
			err     error
		}
		start := make(chan struct{})
		done := make(chan reply, n)
		for i := 0; i < n; i++ {
			go func() {
				<-start
				a, err := repo.GetPubById(ctx, 42)
				done <- reply{a, err}
			}()
		}
		close(start)
		var first Article
		for i := 0; i < n; i++ {
			result := await(t, done)
			if i == 0 {
				first = result.article
			}
			if result.err != nil || result.article.ID != 42 || result.article != first {
				t.Fatalf("bad response: %+v", result)
			}
		}
		return first
	}
	old := parallel(dbRepo)
	direct := dbRepo.calls.Swap(0)
	if got := parallel(cache); got != old || direct != n || dbRepo.calls.Load() != 1 {
		t.Fatalf("direct=%d cached=%d result=%+v", direct, dbRepo.calls.Load(), got)
	}
	if a, err := cache.GetPubById(ctx, 42); err != nil || a != old || dbRepo.calls.Load() != 1 {
		t.Fatalf("hot hit returned %+v: %v loads=%d", a, err, dbRepo.calls.Load())
	}
	ttl, err := client.TTL(ctx, articleCacheKey(42)).Result()
	if err != nil || ttl < 90*time.Second || ttl > 149*time.Second {
		t.Fatalf("TTL=%s err=%v", ttl, err)
	}
	t.Log("ARTICLE_READ id=42 requests=32 direct_mysql=32 cached_cold_mysql=1 next_hot_mysql=0")

	if _, err := db.ExecContext(ctx, "UPDATE published_articles SET content = ? WHERE id = 42", "verified post-update content"); err != nil {
		t.Fatal(err)
	}
	if a, err := cache.GetPubById(ctx, 42); err != nil || a != old {
		t.Fatalf("read before invalidation: %+v %v", a, err)
	}
	if err := cache.Invalidate(ctx, 42); err != nil {
		t.Fatal(err)
	}
	fresh, err := cache.GetPubById(ctx, 42)
	if err != nil || fresh.Content != "verified post-update content" || dbRepo.calls.Load() != 2 {
		t.Fatalf("read after invalidation: %+v %v", fresh, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// 真实 TCP 建连，但对端永远不回应 Redis 协议。
	silent := redis.NewClient(&redis.Options{
		Addr: ln.Addr().String(), ContextTimeoutEnabled: true, MaxRetries: -1,
	})
	defer ln.Close()
	defer silent.Close()
	before := dbRepo.calls.Load()
	got, err := NewCachedArticleRepository(dbRepo, silent).GetPubById(ctx, 42)
	if err != nil || got != fresh || dbRepo.calls.Load() != before+1 {
		t.Fatalf("fallback: %+v %v", got, err)
	}
	t.Log("ARTICLE_READ update_then_del=fresh; silent_redis=mysql_fallback")
}

type claimObserver struct {
	*ReadCounter
	finished chan error
}

func (o claimObserver) ConsumeClaim(s sarama.ConsumerGroupSession, c sarama.ConsumerGroupClaim) error {
	err := o.ReadCounter.ConsumeClaim(s, c)
	o.finished <- err
	return err
}

func TestDecodeReadEventInvalidIDs(t *testing.T) {
	_, err := decodeReadEvent([]byte(`{"event_id":"123","article_id":42,"uid":7}`))
	if err == nil || err.Error() != "read event has invalid IDs" {
		t.Fatalf("unexpected decode result: %v", err)
	}
}

func TestRealKafkaReadDeadLetter(t *testing.T) {
	db := labMySQL(t)
	brokers := strings.Split(os.Getenv("WEBOOK_KAFKA_BROKERS"), ",")
	cfg := readKafkaConfig()
	cfg.Producer.Return.Successes = true
	cfg.Consumer.Group.Session.Timeout = 5 * time.Second
	cfg.Consumer.Group.Heartbeat.Interval = time.Second
	cfg.Consumer.Offsets.AutoCommit.Interval = 100 * time.Millisecond

	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	publisher, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	dlq, err := newKafkaReadDLQ(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer dlq.producer.Close()
	poison := []byte{0xff, '{'}
	good := []byte(`{"event_id":"aabbccddaabbccddaabbccddaabbccdd","article_id":44,"uid":7}`)
	send := func(raw []byte, offset int64) {
		t.Helper()
		p, o, err := publisher.SendMessage(&sarama.ProducerMessage{Topic: readTopic, Value: sarama.ByteEncoder(raw)})
		if err != nil || p != 0 || o != offset {
			t.Fatalf("source publish partition=%d offset=%d: %v", p, o, err)
		}
	}
	send(poison, 0)
	send(good, 1)
	offset := func() int64 {
		t.Helper()
		response, err := admin.ListConsumerGroupOffsets(readGroup, map[string][]int32{readTopic: {0}})
		if err != nil {
			t.Fatal(err)
		}
		block := response.GetBlock(readTopic, 0)
		if block == nil || block.Err != sarama.ErrNoError {
			t.Fatalf("invalid committed offset: %+v", block)
		}
		return block.Offset
	}
	count := func() int {
		t.Helper()
		var n int
		if err := db.QueryRow("SELECT read_count FROM article_read_counts WHERE article_id = 44").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	run := func(handler sarama.ConsumerGroupHandler) (context.CancelFunc, <-chan error) {
		t.Helper()
		group, err := sarama.NewConsumerGroup(brokers, readGroup, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 28*time.Second)
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() {
			err := group.Consume(ctx, []string{readTopic}, handler)
			done <- errors.Join(err, group.Close())
		}()
		return cancel, done
	}

	handler := claimObserver{ReadCounter: &ReadCounter{db: db, dlq: dlq}, finished: make(chan error, 1)}
	_, done := run(handler)
	if err := await(t, handler.finished); err == nil || !strings.Contains(err.Error(), "publish read dead letter") {
		t.Fatalf("expected DLQ failure, got %v", err)
	}
	if err := await(t, done); err != nil {
		t.Fatal(err)
	}
	if o, n := offset(), count(); o != -1 || n != 0 {
		t.Fatalf("DLQ unavailable: offset=%d read_count=%d", o, n)
	}
	t.Log("DLQ_ABSENT source_offset=0 committed_offset=-1 mysql_read_count=0")

	if err := admin.CreateTopic(readDLQTopic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
		t.Fatal(err)
	}
	cancel, done := run(&ReadCounter{db: db, dlq: dlq})
	for deadline := time.Now().Add(12 * time.Second); offset() != 2; {
		if time.Now().After(deadline) {
			t.Fatal("offset 2 not committed")
		}
		time.Sleep(120 * time.Millisecond)
	}
	cancel()
	if err := await(t, done); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if n := count(); n != 1 {
		t.Fatalf("expected one good read, got %d", n)
	}
	consumer, err := sarama.NewConsumer(brokers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	part, err := consumer.ConsumePartition(readDLQTopic, 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatal(err)
	}
	defer part.Close()
	msg := await(t, part.Messages())
	var letter ReadDeadLetter
	if msg == nil {
		t.Fatal("DLQ partition closed")
	}
	err = json.Unmarshal(msg.Value, &letter)
	if err != nil || !bytes.Equal(letter.Value, poison) || letter.Topic != readTopic ||
		letter.Partition != 0 || letter.Offset != 0 || !strings.Contains(letter.Reason, "decode read event") ||
		string(msg.Key) != fmt.Sprintf("%s/0/0", readTopic) {
		t.Fatalf("DLQ message=%+v key=%s: %v", letter, msg.Key, err)
	}
	t.Logf("DLQ_RECOVERED committed_offset=2 mysql_read_count=1 original_bytes=%x reason=decode_read_event", letter.Value)

	// 格式正确但数据库事务失败，不属于毒丸；仍停在 offset=2。
	send([]byte(`{"event_id":"11223344112233441122334411223344","article_id":43,"uid":7}`), 2)
	_, done = run(handler)
	if err := await(t, handler.finished); err == nil || !strings.Contains(err.Error(), "missing read counter") {
		t.Fatalf("expected transactional failure, got %v", err)
	}
	if err := await(t, done); err != nil {
		t.Fatal(err)
	}
	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	end, err := client.GetOffset(readDLQTopic, 0, sarama.OffsetNewest)
	if err != nil || end != 1 || offset() != 2 || count() != 1 {
		t.Fatalf("DLQ end=%d offset=%d count=%d error=%v", end, offset(), count(), err)
	}
	var receipts int
	if err := db.QueryRow("SELECT COUNT(*) FROM processed_read_events WHERE event_id = '11223344112233441122334411223344'").Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("failed transaction receipt count=%d err=%v", receipts, err)
	}
	t.Log("MYSQL_FAILURE source_offset=2 committed_offset=2 receipts=0 dlq_records=1")
}
