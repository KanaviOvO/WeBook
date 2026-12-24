package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// MySQLArticleRepository 用同一个数据库连接池查询已发布文章。
type MySQLArticleRepository struct {
	db *sql.DB
}

func NewMySQLArticleRepository(db *sql.DB) *MySQLArticleRepository {
	return &MySQLArticleRepository{db: db}
}

func (r *MySQLArticleRepository) GetPubById(ctx context.Context, id int64) (Article, error) {
	const query = `SELECT id, title, content FROM published_articles WHERE id = ?`

	var article Article
	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&article.ID, &article.Title, &article.Content,
	)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// 把数据库的“没查到行”翻译成业务层认识的错误。
		return Article{}, ErrArticleNotFound
	case err != nil:
		return Article{}, fmt.Errorf("query published article %d: %w", id, err)
	default:
		return article, nil
	}
}
