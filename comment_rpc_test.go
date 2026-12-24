package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"webook-rebuild/api/commentv1"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// 即使不经过 HTTP，服务端也负责校验所有参数。
func TestCommentRPCValidation(t *testing.T) {
	ctx := context.Background()
	s := &CommentRPCServer{store: &demoComments{library: newDemoStore().articles}}
	check := func(err error) {
		t.Helper()
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument, got %v", err)
		}
	}
	_, err := s.List(ctx, &commentv1.ListRequest{ArticleId: 42, Before: -1})
	check(err)
	_, err = s.Delete(ctx, &commentv1.DeleteRequest{ArticleId: 42, Uid: 1, CommentId: 0})
	check(err)
	for _, req := range []*commentv1.CreateRequest{
		{ArticleId: 42, Uid: 0, Content: "hello"},
		{ArticleId: 42, Uid: 1, Content: "hello", ReplyTo: -1},
		{ArticleId: 42, Uid: 1, Content: "   "},
		{ArticleId: 42, Uid: 1, Content: strings.Repeat("字", 501)},
	} {
		_, err = s.Create(ctx, req)
		check(err)
	}
	msg := strings.Repeat("📖", 500)
	c, err := s.Create(ctx, &commentv1.CreateRequest{ArticleId: 42, Uid: 1, Content: " " + msg + " "})
	if err != nil || c.Content != msg || c.CreatedMs <= 0 {
		t.Fatalf("500 Unicode chars: %v", err)
	}
}

func commentEndpoint(t *testing.T, client commentv1.CommentServiceClient) func(string, string, string, int) []byte {
	t.Helper()
	auth := NewJWTAuth([]byte(strings.Repeat("x", 32)), newDemoStore())
	token, err := auth.issueToken(1)
	if err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	mountComments(r, auth, client)
	return func(method, path, body string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, rec.Code, want, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
}

func TestCommentUnavailable(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///offline", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return nil, net.ErrClosed }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	call := commentEndpoint(t, commentv1.NewCommentServiceClient(conn))
	data := call(http.MethodGet, "/articles/pub/42/comments", "", 503)
	var result Result
	if json.Unmarshal(data, &result) != nil || result.Code != 18 {
		t.Fatalf("bad error mapping: %s", data)
	}
}

// 只由临时 MySQL 测试调用。用独立二进制验证 comment 角色、TCP 和数据库装配。
func checkCommentProcess(t *testing.T, ctx context.Context, dsn string) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "webook-test.exe")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build comment binary: %v: %s", err, out)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	child := exec.CommandContext(ctx, bin, "comment")
	child.Env = append(os.Environ(), "WEBOOK_COMMENT_LISTEN_ADDR="+addr, "WEBOOK_MYSQL_DSN="+dsn)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := commentv1.NewCommentServiceClient(conn)
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := client.List(ready, &commentv1.ListRequest{ArticleId: 44}, grpc.WaitForReady(true)); err != nil {
		t.Fatalf("comment process readiness: %v", err)
	}
	call := commentEndpoint(t, client)
	const path = "/articles/pub/44/comments"
	empty := func() {
		b := call("GET", path, "", 200)
		var page struct{ Data commentPage }
		if json.Unmarshal(b, &page) != nil || page.Data.Items == nil || len(page.Data.Items) != 0 || page.Data.Total != 0 || page.Data.Next != 0 {
			t.Fatalf("expected an empty page with items:[]; got %s", b)
		}
	}
	empty()
	var created struct{ Data Comment }
	b := call("POST", path, `{"content":"  独立进程联调  "}`, 201)
	if json.Unmarshal(b, &created) != nil || created.Data.ID <= 0 || created.Data.UID != 1 || created.Data.Content != "独立进程联调" {
		t.Fatalf("create through TCP: %s", b)
	}
	id := created.Data.ID
	_, err = client.Delete(ctx, &commentv1.DeleteRequest{ArticleId: 44, Uid: 2, CommentId: id})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unexpected owner check: %v", err)
	}
	page, err := client.List(ctx, &commentv1.ListRequest{ArticleId: 44})
	if err != nil || len(page.Items) != 1 || page.Items[0].Id != id {
		t.Fatalf("persisted page: %v %v", page, err)
	}
	call("DELETE", path+"/"+strconv.FormatInt(id, 10), "", 204)
	empty()
}
