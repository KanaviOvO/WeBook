package main

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/IBM/sarama"
)

// 仅由 Article 的后台投递协程使用。没有待发事件时不建立 Kafka 连接。
type kafkaReadSender struct {
	brokers  []string
	producer sarama.SyncProducer
}

func (s *kafkaReadSender) close() {
	if s.producer != nil {
		if err := s.producer.Close(); err != nil {
			log.Printf("close read producer: %v", err)
		}
		s.producer = nil
	}
}

func (s *kafkaReadSender) send(event ReadEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if s.producer == nil {
		cfg := readKafkaConfig()
		cfg.Producer.Return.Successes = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Retry.Max = 2
		cfg.Producer.Timeout = 2 * time.Second
		cfg.Metadata.Retry.Max = 1
		cfg.Metadata.Timeout = 3 * time.Second
		cfg.Net.DialTimeout = 2 * time.Second
		cfg.Net.ReadTimeout = 3 * time.Second
		cfg.Net.WriteTimeout = 2 * time.Second
		p, err := sarama.NewSyncProducer(s.brokers, cfg)
		if err != nil {
			return err
		}
		s.producer = p
	}
	// 等到 broker 确认才允许删待发记录。超时结果不确定时也使用原 event_id 重投。
	_, _, err = s.producer.SendMessage(&sarama.ProducerMessage{
		Topic: readTopic,
		Key:   sarama.StringEncoder(strconv.FormatInt(event.ArticleID, 10)),
		Value: sarama.ByteEncoder(body),
	})
	if err != nil {
		s.close()
	}
	return err
}

func (q *readOutbox) run(ctx context.Context, brokers []string) {
	sender := kafkaReadSender{brokers: brokers}
	defer sender.close()
	var failures int64
	for ctx.Err() == nil {
		found, err := q.relayOne(ctx, sender.send)
		if ctx.Err() != nil {
			return
		}
		delay := 250 * time.Millisecond
		if err != nil {
			// 除单条事件的持久化重试时间外，连续故障也要让整个 worker 放慢。
			failures++
			delay = readRetryDelay(failures)
			log.Printf("read outbox: %v; worker retry in %v", err, delay)
		} else {
			failures = 0
			if found {
				continue // 有积压时连续发送，不为每条事件额外等待轮询间隔。
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// 停机时最多等一个排空预算；未确认的记录仍在 MySQL，重启后可恢复。
func (q *readOutbox) start(ctx context.Context, brokers []string) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.run(ctx, brokers)
	}()
	return func() {
		cancel()
		timer := time.NewTimer(shutdownGrace)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			log.Print("stopping read outbox: in-flight record will be retried after its lease expires")
		}
	}
}
