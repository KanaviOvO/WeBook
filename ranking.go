package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

const rankingKey = "webook:ranking:top"
const rankingLimit = 10
const rankingTTL = 5 * time.Minute

type RankedArticle struct {
	ArticleID int64  `json:"article_id"`
	Title     string `json:"title"`
	ReadCount int64  `json:"read_count"`
	LikeCount int64  `json:"like_count"`
	Score     int64  `json:"score"`
}

type RankingSnapshot struct {
	GeneratedAt time.Time       `json:"generated_at"`
	Items       []RankedArticle `json:"items"`
}

type RankingCache struct {
	client *redis.Client
}

func NewRankingCache(client *redis.Client) *RankingCache {
	return &RankingCache{client: client}
}

func (c *RankingCache) Save(ctx context.Context, snapshot RankingSnapshot) error {
	body, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, rankingKey, body, rankingTTL).Err()
}

func (c *RankingCache) Load(ctx context.Context) (RankingSnapshot, error) {
	body, err := c.client.Get(ctx, rankingKey).Bytes()
	if err != nil {
		return RankingSnapshot{}, err
	}
	var snapshot RankingSnapshot
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return RankingSnapshot{}, err
	}
	return snapshot, nil
}

func buildRanking(ctx context.Context, db *sql.DB) ([]RankedArticle, error) {
	const query = `SELECT a.id, a.title, COALESCE(r.read_count, 0), COALESCE(l.like_count, 0),
		COALESCE(r.read_count, 0) + 5 * COALESCE(l.like_count, 0) AS score
		FROM published_articles a
		LEFT JOIN article_read_counts r ON r.article_id = a.id
		LEFT JOIN article_like_counts l ON l.article_id = a.id
		ORDER BY score DESC, a.id ASC LIMIT ?`
	rows, err := db.QueryContext(ctx, query, rankingLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]RankedArticle, 0, rankingLimit)
	for rows.Next() {
		var item RankedArticle
		if err := rows.Scan(&item.ArticleID, &item.Title, &item.ReadCount, &item.LikeCount, &item.Score); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func runRankRefresh() error {
	dsn, addr := os.Getenv("WEBOOK_MYSQL_DSN"), os.Getenv("WEBOOK_REDIS_ADDR")
	if dsn == "" || addr == "" {
		return errors.New("set WEBOOK_MYSQL_DSN and WEBOOK_REDIS_ADDR before starting rank-refresh")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	defer client.Close()
	cache := NewRankingCache(client)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	items, err := buildRanking(ctx, db)
	if err != nil {
		return fmt.Errorf("build ranking: %w", err)
	}
	snapshot := RankingSnapshot{GeneratedAt: time.Now().UTC(), Items: items}
	if err := cache.Save(ctx, snapshot); err != nil {
		return fmt.Errorf("save ranking: %w", err)
	}
	return nil
}
