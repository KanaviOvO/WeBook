package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/go-sql-driver/mysql"
)

const readTopic = "webook.article.read"
const readGroup = "webook.read-counter"

type ReadEvent struct {
	EventID   string `json:"event_id"`
	ArticleID int64  `json:"article_id"`
	UID       int64  `json:"uid"`
}

func NewReadEvent(articleID, uid int64) (ReadEvent, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return ReadEvent{}, err
	}
	return ReadEvent{EventID: hex.EncodeToString(id[:]), ArticleID: articleID, UID: uid}, nil
}

func readKafkaConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_6_0_0
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	return cfg
}

type ReadCounter struct {
	db  *sql.DB
	dlq ReadDeadLetterSink
}

func (*ReadCounter) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (*ReadCounter) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func decodeReadEvent(raw []byte) (ReadEvent, error) {
	var event ReadEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return ReadEvent{}, fmt.Errorf("decode read event: %w", err)
	}
	_, idErr := hex.DecodeString(event.EventID)
	if len(event.EventID) != 32 || idErr != nil || event.ArticleID <= 0 || event.UID <= 0 {
		return ReadEvent{}, errors.New("read event has invalid IDs")
	}
	return event, nil
}

func (c *ReadCounter) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		if err := session.Context().Err(); err != nil {
			return err
		}
		event, err := decodeReadEvent(message.Value)
		switch {
		case err != nil:
			if c.dlq == nil {
				return err
			}
			letter := ReadDeadLetter{
				Topic: message.Topic, Partition: message.Partition, Offset: message.Offset,
				Reason: err.Error(), Value: message.Value,
			}
			if err := c.dlq.Publish(letter); err != nil {
				log.Printf("read DLQ %s/%d/%d: %v", message.Topic, message.Partition, message.Offset, err)
				return fmt.Errorf("publish read dead letter: %w", err)
			}
			log.Printf("read DLQ acknowledged %s/%d/%d: %s", message.Topic, message.Partition, message.Offset, letter.Reason)
		default:
			if err := c.applyRead(session.Context(), event); err != nil {
				log.Printf("read counter offset=%d: %v", message.Offset, err)
				return err
			}
		}
		// 要么毒丸已进入 DLQ，要么有效事件已成功应用。两者都不能提前标记。
		session.MarkMessage(message, "")
	}
	return nil
}

func (c *ReadCounter) applyRead(ctx context.Context, event ReadEvent) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, "INSERT INTO processed_read_events (event_id) VALUES (?)", event.EventID)
	var dbErr *mysql.MySQLError
	if errors.As(err, &dbErr) && dbErr.Number == 1062 {
		return nil // 这条事件已提交过；本次不再加计数。
	}
	if err != nil {
		return fmt.Errorf("record read event: %w", err)
	}

	res, err := tx.ExecContext(ctx,
		"UPDATE article_read_counts SET read_count = read_count + 1 WHERE article_id = ?", event.ArticleID)
	if err != nil {
		return fmt.Errorf("increment read count: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("missing read counter for article %d", event.ArticleID)
	}
	return tx.Commit()
}

func runReadCounter() error {
	dsn, addr := os.Getenv("WEBOOK_MYSQL_DSN"), os.Getenv("WEBOOK_KAFKA_BROKERS")
	if dsn == "" || addr == "" {
		return errors.New("set WEBOOK_MYSQL_DSN and WEBOOK_KAFKA_BROKERS before starting read-counter")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	brokers := strings.Split(addr, ",")
	dlq, err := newKafkaReadDLQ(brokers)
	if err != nil {
		return err
	}
	defer dlq.producer.Close()
	group, err := sarama.NewConsumerGroup(brokers, readGroup, readKafkaConfig())
	if err != nil {
		return err
	}
	defer group.Close()

	ctx, stop := shutdownSignal()
	defer stop()
	handler := &ReadCounter{db: db, dlq: dlq}
	for ctx.Err() == nil {
		if err := group.Consume(ctx, []string{readTopic}, handler); err != nil {
			return err
		}
	}
	return nil
}
