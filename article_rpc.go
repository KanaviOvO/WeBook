package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"

	"github.com/redis/go-redis/v9"
	"webook-rebuild/api/articlev1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ArticleRPCServer struct {
	articlev1.UnimplementedArticleServiceServer
	svc *ArticleService
}

func (a *ArticleRPCServer) GetPubById(ctx context.Context, req *articlev1.GetPubByIdRequest) (*articlev1.GetPubByIdResponse, error) {
	log.Printf("article RPC: aid=%d uid=%d", req.GetAid(), req.GetUid())
	article, err := a.svc.GetPubById(ctx, req.GetAid(), req.GetUid())
	switch {
	case errors.Is(err, ErrReadNotStored):
		log.Printf("persist read event article=%d: %v", req.GetAid(), err)
		return nil, status.Error(codes.Unavailable, "read event storage unavailable")
	case errors.Is(err, ErrArticleNotFound):
		return nil, status.Error(codes.NotFound, "article not found")
	case err != nil:
		log.Printf("get published article: %v", err)
		return nil, status.Error(codes.Internal, "article query failed")
	}

	return &articlev1.GetPubByIdResponse{
		Article: &articlev1.Article{
			Id:      article.ID,
			Title:   article.Title,
			Content: article.Content,
		},
	}, nil
}

func runArticleServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return fmt.Errorf("set WEBOOK_MYSQL_DSN before starting the article server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	var repo ArticleRepository = NewMySQLArticleRepository(db)
	if addr := os.Getenv("WEBOOK_REDIS_ADDR"); addr != "" {
		cache := redis.NewClient(&redis.Options{
			Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1,
		})
		defer cache.Close()
		repo = NewCachedArticleRepository(repo, cache)
	}
	ctx, stop := shutdownSignal()
	defer stop()
	var events ReadEventQueue
	if addrs := os.Getenv("WEBOOK_KAFKA_BROKERS"); addrs != "" {
		outbox := &readOutbox{db: db}
		stopRelay := outbox.start(ctx, strings.Split(addrs, ","))
		defer stopRelay()
		events = outbox
	} else {
		log.Print("WEBOOK_KAFKA_BROKERS unset: read events disabled")
	}
	svc := NewArticleService(repo, events)
	handler := &ArticleRPCServer{svc: svc}
	server := grpc.NewServer()
	articlev1.RegisterArticleServiceServer(server, handler)

	listener, err := net.Listen("tcp", envAddress("WEBOOK_ARTICLE_LISTEN_ADDR", articleRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
