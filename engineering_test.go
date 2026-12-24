package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"webook-rebuild/api/articlev1"
	"webook-rebuild/api/interactivev1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestMySQLPoolConfig(t *testing.T) {
	t.Setenv("WEBOOK_MYSQL_MAX_OPEN_CONNS", "4")
	t.Setenv("WEBOOK_MYSQL_MAX_IDLE_CONNS", "2")
	t.Setenv("WEBOOK_MYSQL_CONN_MAX_LIFETIME", "90s")
	t.Setenv("WEBOOK_MYSQL_CONN_MAX_IDLE_TIME", "30s")
	cfg, err := readMySQLPoolConfig()
	if err != nil || cfg != (mysqlPoolConfig{4, 2, 90 * time.Second, 30 * time.Second}) {
		t.Fatalf("cfg=%+v err=%v", cfg, err)
	}
	t.Setenv("WEBOOK_MYSQL_MAX_IDLE_CONNS", "5")
	if _, err := readMySQLPoolConfig(); err == nil {
		t.Fatal("maxIdle above maxOpen was accepted")
	}
}

type probeClient struct {
	interactivev1.InteractiveServiceClient
	panicNext bool
}

func (c *probeClient) Get(context.Context, *interactivev1.GetRequest, ...grpc.CallOption) (*interactivev1.GetResponse, error) {
	if c.panicNext {
		c.panicNext = false
		panic("injected half-open panic")
	}
	return &interactivev1.GetResponse{}, nil
}

func TestHalfOpenPanicReleasesProbe(t *testing.T) {
	h := NewArticleHandler(nil, &probeClient{panicNext: true})
	h.breaker.openUntil = time.Now().Add(-time.Second)
	func() {
		defer func() {
			if got := recover(); got != "injected half-open panic" {
				t.Errorf("panic=%v", got)
			}
		}()
		_, _ = h.queryInteraction(context.Background(), 42, 7)
	}()
	if _, err := h.queryInteraction(context.Background(), 42, 7); err != nil {
		t.Fatal(err)
	}
	t.Log("panic propagated; next half-open probe reached RPC and closed breaker")
}

type drainArticle struct {
	articlev1.UnimplementedArticleServiceServer
	handle func(context.Context) error
}

func (a drainArticle) GetPubById(ctx context.Context, _ *articlev1.GetPubByIdRequest) (*articlev1.GetPubByIdResponse, error) {
	return &articlev1.GetPubByIdResponse{}, a.handle(ctx)
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting")
		var zero T
		return zero
	}
}

func TestBoundedServerDrain(t *testing.T) {
	for _, protocol := range []string{"HTTP", "gRPC"} {
		for _, force := range []bool{false, true} {
			name := "drain"
			if force {
				name = "force"
			}
			t.Run(protocol+"/"+name, func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				entered, release := make(chan struct{}), make(chan struct{})
				defer close(release)
				finished := make(chan struct{})
				handle := func(ctx context.Context) error {
					defer close(finished)
					close(entered)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
						return nil
					}
				}
				grace := 2 * time.Second
				if force {
					grace = 120 * time.Millisecond
				}
				serverDone, requestDone := make(chan error, 1), make(chan error, 1)
				if protocol == "HTTP" {
					srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
						if handle(req.Context()) == nil {
							_, _ = io.WriteString(w, "article")
						}
					})}
					go func() { serverDone <- serveHTTP(ctx, ln, srv, grace) }()
					client := &http.Client{Timeout: 6 * time.Second}
					go func() {
						resp, err := client.Get("http://" + ln.Addr().String())
						if err == nil {
							_, err = io.ReadAll(resp.Body)
							resp.Body.Close()
						}
						requestDone <- err
					}()
				} else {
					srv := grpc.NewServer()
					articlev1.RegisterArticleServiceServer(srv, drainArticle{handle: handle})
					go func() { serverDone <- serveGRPC(ctx, ln, srv, grace) }()
					conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					go func() {
						rpcCtx, stop := context.WithTimeout(context.Background(), 6*time.Second)
						defer stop()
						_, err := articlev1.NewArticleServiceClient(conn).GetPubById(rpcCtx, &articlev1.GetPubByIdRequest{})
						requestDone <- err
					}()
				}
				await(t, entered)
				start := time.Now()
				cancel()
				// 等到监听端口真正关闭，证明活跃请求此时仍在排空。
				for deadline := time.Now().Add(time.Second); ; {
					conn, e := net.DialTimeout("tcp", ln.Addr().String(), 50*time.Millisecond)
					if e != nil {
						break
					}
					conn.Close()
					if time.Now().After(deadline) {
						t.Fatal("listener stayed open after cancellation")
					}
					time.Sleep(time.Millisecond)
				}
				if !force {
					select {
					case <-finished:
						t.Fatal("in-flight work ended before being released")
					default:
					}
					release <- struct{}{}
				}
				err = await(t, requestDone)
				if (err != nil) != force {
					t.Fatalf("force=%v: request error=%v", force, err)
				}
				if err := await(t, serverDone); err != nil {
					t.Fatal(err)
				}
				await(t, finished)
				if elapsed := time.Since(start); force && (elapsed < grace || elapsed > time.Second) {
					t.Fatalf("forced stop elapsed=%s, grace=%s", elapsed, grace)
				}
				t.Logf("listener closed; inflight_request_error=%t; server exit=ok", force)
			})
		}
	}
}
