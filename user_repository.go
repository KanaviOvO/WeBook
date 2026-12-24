package main

import (
	"context"
	"database/sql"
	"errors"

	"github.com/go-sql-driver/mysql"
)

var (
	errEmailTaken  = errors.New("email already registered")
	errUserMissing = errors.New("account not found")
)

type UserRepository interface {
	Create(ctx context.Context, email string, hash []byte) (int64, error)
	Lookup(ctx context.Context, email string) (int64, []byte, error)
}

type MySQLUserRepository struct {
	db *sql.DB
}

func (r *MySQLUserRepository) Create(ctx context.Context, email string, hash []byte) (int64, error) {
	// 直接 INSERT；两个并发注册只能有一个通过唯一索引。
	result, err := r.db.ExecContext(ctx, "INSERT INTO users (email, password_hash) VALUES (?, ?)", email, hash)
	if err != nil {
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) && dbErr.Number == 1062 {
			return 0, errEmailTaken
		}
		return 0, err
	}
	return result.LastInsertId()
}

func (r *MySQLUserRepository) Lookup(ctx context.Context, email string) (int64, []byte, error) {
	var uid int64
	var hash []byte
	err := r.db.QueryRowContext(ctx, "SELECT id, password_hash FROM users WHERE email = ?", email).Scan(&uid, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, errUserMissing
	}
	return uid, hash, err
}
