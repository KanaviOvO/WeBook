package main

import (
	"context"
	"errors"
	"fmt"
)

// Article 是业务层用的文章，不负责定义 JSON 格式。
type Article struct {
	ID      int64
	Title   string
	Content string
}

var ErrArticleNotFound = errors.New("article not found")

// ArticleRepository 是文章业务需要的存储能力。
type ArticleRepository interface {
	GetPubById(ctx context.Context, id int64) (Article, error)
}

var ErrReadNotStored = errors.New("read event not durably accepted")

type ArticleService struct {
	repo   ArticleRepository
	events ReadEventQueue
}

func NewArticleService(repo ArticleRepository, events ReadEventQueue) *ArticleService {
	return &ArticleService{repo: repo, events: events}
}

func (s *ArticleService) GetPubById(ctx context.Context, id, uid int64) (Article, error) {
	article, err := s.repo.GetPubById(ctx, id)
	if err != nil {
		return Article{}, err
	}
	if s.events != nil && uid > 0 {
		event, err := NewReadEvent(id, uid)
		if err != nil {
			return Article{}, fmt.Errorf("%w: create: %w", ErrReadNotStored, err)
		}
		if err := s.events.Enqueue(ctx, event); err != nil {
			return Article{}, fmt.Errorf("%w: enqueue: %w", ErrReadNotStored, err)
		}
	}
	return article, nil
}
