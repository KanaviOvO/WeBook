package main

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

const revokedSessionPrefix = "webook:revoked:"

type RedisSessions struct {
	client *redis.Client
}

func NewRedisSessions(client *redis.Client) *RedisSessions {
	return &RedisSessions{client: client}
}

func (s *RedisSessions) IsRevoked(ctx context.Context, ssid string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	count, err := s.client.Exists(ctx, revokedSessionPrefix+ssid).Result()
	return count > 0, err
}

func (s *RedisSessions) Revoke(ctx context.Context, ssid string, expiresAt time.Time) error {
	ttl := time.Until(expiresAt)
	if ttl <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	return s.client.Set(ctx, revokedSessionPrefix+ssid, "1", ttl).Err()
}
