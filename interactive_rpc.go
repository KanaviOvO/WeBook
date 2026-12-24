package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"

	"webook-rebuild/api/interactivev1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type InteractiveRPCServer struct {
	interactivev1.UnimplementedInteractiveServiceServer
	repo interface {
		Get(context.Context, int64, int64) (InteractionStats, error)
		SetLike(context.Context, int64, int64, bool) error
	}
}

func (s *InteractiveRPCServer) Get(ctx context.Context, req *interactivev1.GetRequest) (*interactivev1.GetResponse, error) {
	articleID, uid := req.GetArticleId(), req.GetUid()
	if articleID <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid article ID or user ID")
	}
	stats, err := s.repo.Get(ctx, articleID, uid)
	if errors.Is(err, ErrArticleNotFound) {
		return nil, status.Error(codes.NotFound, "article not found")
	}
	if err != nil {
		log.Printf("get article interactions: %v", err)
		return nil, status.Error(codes.Internal, "interaction query failed")
	}
	return &interactivev1.GetResponse{
		LikeCount: stats.LikeCount,
		Liked:     stats.Liked,
	}, nil
}

func (s *InteractiveRPCServer) SetLike(ctx context.Context, req *interactivev1.SetLikeRequest) (*interactivev1.SetLikeResponse, error) {
	articleID, uid := req.GetArticleId(), req.GetUid()
	if articleID <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid article ID or user ID")
	}

	err := s.repo.SetLike(ctx, articleID, uid, req.GetLike())
	switch {
	case errors.Is(err, ErrArticleNotFound):
		return nil, status.Error(codes.NotFound, "article not found")
	case err != nil:
		log.Printf("set article like: %v", err)
		return nil, status.Error(codes.Internal, "set article like failed")
	default:
		return &interactivev1.SetLikeResponse{}, nil
	}
}

func runInteractiveServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return fmt.Errorf("set WEBOOK_MYSQL_DSN before starting the interactive server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	repo := NewMySQLInteractionRepository(db)
	handler := &InteractiveRPCServer{repo: repo}
	server := grpc.NewServer()
	interactivev1.RegisterInteractiveServiceServer(server, handler)

	listener, err := net.Listen("tcp", envAddress("WEBOOK_INTERACTIVE_LISTEN_ADDR", interactiveRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
