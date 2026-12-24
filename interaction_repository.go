package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

type InteractionStats struct {
	LikeCount int64
	Liked     bool
}

type MySQLInteractionRepository struct {
	db *sql.DB
}

func NewMySQLInteractionRepository(db *sql.DB) *MySQLInteractionRepository {
	return &MySQLInteractionRepository{db: db}
}

func (r *MySQLInteractionRepository) Get(ctx context.Context, articleID, uid int64) (InteractionStats, error) {
	const query = `SELECT c.like_count, EXISTS (
			SELECT 1 FROM article_likes l WHERE l.article_id = c.article_id AND l.user_id = ?
		)
		FROM article_like_counts c WHERE c.article_id = ?`

	var stats InteractionStats
	err := r.db.QueryRowContext(ctx, query, uid, articleID).Scan(&stats.LikeCount, &stats.Liked)
	if errors.Is(err, sql.ErrNoRows) {
		return InteractionStats{}, ErrArticleNotFound
	}
	if err != nil {
		return InteractionStats{}, fmt.Errorf("query likes for article %d: %w", articleID, err)
	}
	return stats, nil
}

func (r *MySQLInteractionRepository) SetLike(ctx context.Context, articleID, uid int64, like bool) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin like transaction: %w", err)
	}
	defer tx.Rollback()

	// 同一篇文章的写请求先抢同一行锁，且都按“计数行 → 关系行”的顺序拿锁。
	var lockedID int64
	err = tx.QueryRowContext(ctx, "SELECT article_id FROM article_like_counts WHERE article_id = ? FOR UPDATE", articleID).Scan(&lockedID)
	if errors.Is(err, sql.ErrNoRows) {
		if !like {
			return nil // 保持原来的语义：取消一个不存在的关系也是成功。
		}
		return ErrArticleNotFound
	}
	if err != nil {
		return fmt.Errorf("lock like count for article %d: %w", articleID, err)
	}

	delta, err := changeLikeRelation(ctx, tx, articleID, uid, like)
	if err != nil {
		return err
	}
	if delta != 0 {
		const query = `UPDATE article_like_counts SET like_count = like_count + ? WHERE article_id = ?`
		if _, err := tx.ExecContext(ctx, query, delta, articleID); err != nil {
			return fmt.Errorf("update like count for article %d: %w", articleID, err)
		}
	}
	return tx.Commit()
}

func changeLikeRelation(ctx context.Context, tx *sql.Tx, articleID, uid int64, like bool) (int64, error) {
	if like {
		const query = `INSERT INTO article_likes (article_id, user_id) VALUES (?, ?)`
		_, err := tx.ExecContext(ctx, query, articleID, uid)
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) && dbErr.Number == 1062 {
			return 0, nil // 复合主键已经存在，没有新增点赞。
		}
		if err != nil {
			return 0, fmt.Errorf("insert like for article %d: %w", articleID, err)
		}
		return 1, nil
	}

	const query = `DELETE FROM article_likes WHERE article_id = ? AND user_id = ?`
	result, err := tx.ExecContext(ctx, query, articleID, uid)
	if err != nil {
		return 0, fmt.Errorf("delete like for article %d: %w", articleID, err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read deleted like rows: %w", err)
	}
	return -deleted, nil
}
