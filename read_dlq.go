package main

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

const readDLQTopic = "webook.article.read.dlq"

// ReadDeadLetter 保留原始位置与字节，修复后可以定位并重放。
// JSON 会把 []byte 编码成 base64，即使原消息不是 UTF-8 也不会丢字节。
type ReadDeadLetter struct {
	Topic     string `json:"source_topic"`
	Partition int32  `json:"source_partition"`
	Offset    int64  `json:"source_offset"`
	Reason    string `json:"reason"`
	Value     []byte `json:"source_value"`
}

type ReadDeadLetterSink interface {
	Publish(ReadDeadLetter) error
}

type KafkaReadDLQ struct {
	producer sarama.SyncProducer
}

func newKafkaReadDLQ(brokers []string) (*KafkaReadDLQ, error) {
	cfg := readKafkaConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Timeout = 2 * time.Second
	cfg.Producer.Retry.Max = 1
	cfg.Metadata.Retry.Max = 1
	cfg.Net.DialTimeout = 2 * time.Second
	cfg.Net.ReadTimeout = 3 * time.Second
	cfg.Net.WriteTimeout = 2 * time.Second
	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, err
	}
	return &KafkaReadDLQ{producer: producer}, nil
}

func (d *KafkaReadDLQ) Publish(letter ReadDeadLetter) error {
	raw, err := json.Marshal(letter)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s/%d/%d", letter.Topic, letter.Partition, letter.Offset)
	// 等待 broker ACK；只把消息交给本地 producer 不够。
	_, _, err = d.producer.SendMessage(&sarama.ProducerMessage{
		Topic: readDLQTopic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(raw),
	})
	return err
}
