package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// Opt-in test. Start a fresh, loopback-only MySQL instance. Never open the
// normal project DSN or use the existing Windows service or its data directory.
func TestMySQLCommentStore(t *testing.T) {
	bin := os.Getenv("WEBOOK_TEST_MYSQLD")
	if bin == "" {
		t.Skip("set WEBOOK_TEST_MYSQLD to an absolute MySQL 8 mysqld path")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute path")
	}
	dir := t.TempDir()
	base := filepath.Dir(filepath.Dir(bin))
	data := filepath.Join(dir, "mysql")
	args := []string{"--no-defaults", "--basedir=" + base, "--datadir=" + data, "--log-error=" + filepath.Join(dir, "mysql.err")}
	if runtime.GOOS == "windows" {
		// Otherwise CommandContext controls the supervisor, not the database.
		args = append(args, "--no-monitor")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, bin, append(args, "--initialize")...).Run(); err != nil {
		t.Fatalf("initialize clean MySQL data directory: %v", err)
	}
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	password := hex.EncodeToString(buf)
	initPath := filepath.Join(dir, "setup.sql")
	setup := fmt.Sprintf("CREATE DATABASE wbtest CHARACTER SET utf8mb4;\nCREATE USER 'wbtest'@'127.0.0.1' IDENTIFIED BY '%s';\nGRANT ALL ON wbtest.* TO 'wbtest'@'127.0.0.1';\nGRANT SHUTDOWN ON *.* TO 'wbtest'@'127.0.0.1';\n", password)
	if err := os.WriteFile(initPath, []byte(setup), 0600); err != nil {
		t.Fatal(err)
	}
	sock, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := sock.Addr().String()
	port := sock.Addr().(*net.TCPAddr).Port
	sock.Close()
	cmd := exec.CommandContext(ctx, bin, append(args, "--mysqlx=0", "--bind-address=127.0.0.1", "--skip-name-resolve", fmt.Sprintf("--port=%d", port), "--init-file="+initPath)...)
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer func() {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("temporary mysqld exited: %v", err)
			}
		case <-time.After(12 * time.Second):
			cancel()
			<-done
			t.Error("temporary mysqld did not shut down cleanly")
		}
	}()
	db, err := sql.Open("mysql", fmt.Sprintf("wbtest:%s@tcp(%s)/wbtest?multiStatements=true&charset=utf8mb4&timeout=1s", password, addr))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 75; i++ {
		if err = db.PingContext(ctx); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("isolated instance not ready: %v", err)
	}
	defer db.ExecContext(ctx, "SHUTDOWN")
	for _, path := range []string{"schema.sql", "migrations/023_comments.sql", "migrations/024_comment_requests.sql", "migrations/024_comment_requests.sql"} {
		ddl, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, string(ddl)); err != nil {
			t.Fatal(err)
		}
	}
	_, err = db.ExecContext(ctx, "INSERT INTO users(id,email,password_hash) VALUES (1,'a@example.org','test'),(2,'b@example.org','test')")
	if err != nil {
		t.Fatal(err)
	}
	store := sqlComments{db}
	a, err := store.Add(ctx, Comment{ArticleID: 42, UID: 1, Content: "第一条 📖"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Add(ctx, Comment{ArticleID: 44, UID: 2, Content: "跨文章", ReplyTo: a.ID}); !errors.Is(err, errCommentTarget) {
		t.Fatalf("cross article: %v", err)
	}
	if _, err = store.Add(ctx, Comment{ArticleID: 42, UID: 2, Content: "回复", ReplyTo: a.ID}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(store.Remove(ctx, 42, 2, a.ID), errCommentTarget) {
		t.Fatal("wrong owner")
	}
	p, err := store.List(ctx, 42, 0)
	if err != nil || p.Total != 2 || p.Items[0].ReplyUID != 1 || p.Items[1].Content != a.Content {
		t.Fatalf("readback: %+v %v", p, err)
	}
	if err = store.Remove(ctx, 42, 1, a.ID); err != nil {
		t.Fatal(err)
	}
	p, err = store.List(ctx, 42, 0)
	if err != nil || p.Total != 1 || p.Items[0].ReplyUID != 1 {
		t.Fatalf("parent removal: %+v %v", p, err)
	}
	t.Run("HTTPToStandaloneCommentRPC", func(t *testing.T) {
		dsn := fmt.Sprintf("wbtest:%s@tcp(%s)/wbtest?charset=utf8mb4&timeout=1s", password, addr)
		checkCommentProcess(t, ctx, dsn)
	})
	t.Run("ConcurrentCommentReplay", func(t *testing.T) {
		checkCommentReplay(t, store)
	})
}
