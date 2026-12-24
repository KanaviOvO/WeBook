package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const (
	articleCacheOpTimeout = 60 * time.Millisecond
	articleLoadTimeout    = time.Second
	articleCacheTTL       = 2 * time.Minute
)

// CachedArticleRepository 仍然实现 ArticleRepository；MySQL 是事实来源。
type CachedArticleRepository struct {
	source ArticleRepository
	redis  *redis.Client
	loads  singleflight.Group
}

func NewCachedArticleRepository(source ArticleRepository, client *redis.Client) *CachedArticleRepository {
	return &CachedArticleRepository{source: source, redis: client}
}

func articleCacheKey(id int64) string {
	return fmt.Sprintf("webook:article:published:v1:%d", id)
}

func (r *CachedArticleRepository) lookup(ctx context.Context, key string, id int64) (Article, error) {
	ctx, cancel := context.WithTimeout(ctx, articleCacheOpTimeout)
	defer cancel()

	raw, err := r.redis.Get(ctx, key).Bytes()
	if err != nil {
		return Article{}, err
	}
	var article Article
	if err := json.Unmarshal(raw, &article); err != nil {
		return Article{}, err
	}
	if article.ID != id {
		return Article{}, errors.New("cached article ID mismatch")
	}
	return article, nil
}

func (r *CachedArticleRepository) GetPubById(ctx context.Context, id int64) (Article, error) {
	if err := ctx.Err(); err != nil {
		return Article{}, err
	}
	key := articleCacheKey(id)
	article, cacheErr := r.lookup(ctx, key, id)
	if cacheErr == nil {
		return article, nil
	}
	if err := ctx.Err(); err != nil {
		return Article{}, err
	}

	result := r.loads.DoChan(key, func() (any, error) {
		// 合并的是一次加载，不是所有请求的生命周期。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), articleLoadTimeout)
		defer cancel()

		// 另一批请求可能在首次 miss 和本次取到加载权之间已经填完缓存。
		if errors.Is(cacheErr, redis.Nil) {
			if article, err := r.lookup(loadCtx, key, id); err == nil {
				return article, nil
			}
		}
		article, err := r.source.GetPubById(loadCtx, id)
		if err != nil {
			return Article{}, err
		}
		if raw, err := json.Marshal(article); err == nil {
			writeCtx, stop := context.WithTimeout(loadCtx, articleCacheOpTimeout)
			defer stop()
			// TTL 稍微错开；回填失败不改变已经拿到的正文。
			ttl := articleCacheTTL + time.Duration(uint64(id)%30)*time.Second
			_ = r.redis.Set(writeCtx, key, raw, ttl).Err()
		}
		return article, nil
	})

	select {
	case <-ctx.Done():
		return Article{}, ctx.Err()
	case shared := <-result:
		if err := ctx.Err(); err != nil {
			return Article{}, err
		}
		if shared.Err != nil {
			return Article{}, shared.Err
		}
		return shared.Val.(Article), nil
	}
}

// Invalidate 给将来新增的发布/修改路径使用：数据库提交成功后再删缓存。
func (r *CachedArticleRepository) Invalidate(ctx context.Context, id int64) error {
	ctx, cancel := context.WithTimeout(ctx, articleCacheOpTimeout)
	defer cancel()
	return r.redis.Del(ctx, articleCacheKey(id)).Err()
}
