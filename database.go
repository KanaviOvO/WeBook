package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

type mysqlPoolConfig struct {
	maxOpen, maxIdle         int
	maxLifetime, maxIdleTime time.Duration
}

func readMySQLPoolConfig() (mysqlPoolConfig, error) {
	cfg := mysqlPoolConfig{16, 8, 3 * time.Minute, time.Minute}
	for _, option := range []struct {
		key    string
		target *int
	}{
		{"WEBOOK_MYSQL_MAX_OPEN_CONNS", &cfg.maxOpen},
		{"WEBOOK_MYSQL_MAX_IDLE_CONNS", &cfg.maxIdle},
	} {
		if raw := os.Getenv(option.key); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 0 {
				return cfg, fmt.Errorf("%s must be a non-negative integer", option.key)
			}
			*option.target = n
		}
	}
	if cfg.maxOpen == 0 || cfg.maxIdle > cfg.maxOpen {
		return cfg, fmt.Errorf("MySQL pool requires maxOpen > 0 and 0 <= maxIdle <= maxOpen")
	}

	for _, option := range []struct {
		key    string
		target *time.Duration
	}{
		{"WEBOOK_MYSQL_CONN_MAX_LIFETIME", &cfg.maxLifetime},
		{"WEBOOK_MYSQL_CONN_MAX_IDLE_TIME", &cfg.maxIdleTime},
	} {
		if raw := os.Getenv(option.key); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d <= 0 {
				return cfg, fmt.Errorf("%s must be a positive duration, e.g. 30s", option.key)
			}
			*option.target = d
		}
	}
	return cfg, nil
}

func openMySQL(dsn string) (*sql.DB, error) {
	cfg, err := readMySQLPoolConfig()
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// sql.DB 是连接池；每个进程只建立一份，再注入到仓库。
	db.SetMaxOpenConns(cfg.maxOpen)
	db.SetMaxIdleConns(cfg.maxIdle)
	db.SetConnMaxLifetime(cfg.maxLifetime)
	db.SetConnMaxIdleTime(cfg.maxIdleTime)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
