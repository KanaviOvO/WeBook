package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Enqueue 成功表示 MySQL 已确认持久化，并不表示 Kafka 已经收到。
type ReadEventQueue interface {
	Enqueue(context.Context, ReadEvent) error
}

type readOutbox struct {
	db *sql.DB
}

func (q *readOutbox) Enqueue(ctx context.Context, event ReadEvent) error {
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	// 读正文没有额外业务写入。这里唯一的写操作用 InnoDB 的单语句事务。
	_, err := q.db.ExecContext(ctx,
		"INSERT INTO read_event_outbox (event_id, article_id, uid) VALUES (?, ?, ?)",
		event.EventID, event.ArticleID, event.UID)
	return err
}

type readDelivery struct {
	ReadEvent
	attempt int64
}

// claim 在短事务内领取一条。先提交再发 Kafka，网络等待期间不持有数据库锁。
// 如果领取后进程崩溃，租约超时即可重新领取，attempt 递增使旧任务失去修改权。
func (q *readOutbox) claim(ctx context.Context) (readDelivery, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return readDelivery{}, err
	}
	defer tx.Rollback()

	var d readDelivery
	err = tx.QueryRowContext(ctx, `SELECT event_id, article_id, uid, attempts
		FROM read_event_outbox WHERE next_attempt_at <= CURRENT_TIMESTAMP(6)
		ORDER BY next_attempt_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED`).
		Scan(&d.EventID, &d.ArticleID, &d.UID, &d.attempt)
	if err != nil {
		return readDelivery{}, err
	}
	d.attempt++
	_, err = tx.ExecContext(ctx, `UPDATE read_event_outbox
		SET attempts = ?, next_attempt_at = CURRENT_TIMESTAMP(6) + INTERVAL 30 SECOND
		WHERE event_id = ?`, d.attempt, d.EventID)
	if err != nil {
		return readDelivery{}, err
	}
	return d, tx.Commit()
}

func readRetryDelay(attempt int64) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	if attempt >= 6 {
		return 30 * time.Second
	}
	return time.Second << (attempt - 1)
}

// settle 只允许本次领取者操作。确认失败（包括 ACK 后断电）时，保留原 ID 等待重投。
func (q *readOutbox) settle(ctx context.Context, d readDelivery, acked bool) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result sql.Result
	var err error
	if acked {
		result, err = q.db.ExecContext(ctx,
			"DELETE FROM read_event_outbox WHERE event_id = ? AND attempts = ?", d.EventID, d.attempt)
	} else {
		seconds := int64(readRetryDelay(d.attempt) / time.Second)
		result, err = q.db.ExecContext(ctx, `UPDATE read_event_outbox
			SET next_attempt_at = CURRENT_TIMESTAMP(6) + INTERVAL ? SECOND
			WHERE event_id = ? AND attempts = ?`, seconds, d.EventID, d.attempt)
	}
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("delivery lease no longer owned")
	}
	return nil
}

func (q *readOutbox) relayOne(ctx context.Context, send func(ReadEvent) error) (bool, error) {
	d, err := q.claim(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return false, err // 不再发起新请求，租约到期后接手。
	}
	sendErr := send(d.ReadEvent)
	settleErr := q.settle(ctx, d, sendErr == nil)
	if sendErr != nil || settleErr != nil {
		return true, fmt.Errorf("event_id=%s attempt=%d acked=%t: %w",
			d.EventID, d.attempt, sendErr == nil, errors.Join(sendErr, settleErr))
	}
	return true, nil
}
