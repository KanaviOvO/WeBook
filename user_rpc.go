package main

import (
	"context"
	"errors"
	"net"
	"os"

	"webook-rebuild/api/userv1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UserRPCServer struct {
	userv1.UnimplementedUserServiceServer
	svc *UserService
}

func (s *UserRPCServer) Signup(ctx context.Context, req *userv1.Credentials) (*userv1.Identity, error) {
	uid, err := s.svc.Signup(ctx, req.GetEmail(), req.GetPassword())
	return accountResult(uid, err)
}

func (s *UserRPCServer) Login(ctx context.Context, req *userv1.Credentials) (*userv1.Identity, error) {
	uid, err := s.svc.Login(ctx, req.GetEmail(), req.GetPassword())
	return accountResult(uid, err)
}

func accountResult(uid int64, err error) (*userv1.Identity, error) {
	switch {
	case errors.Is(err, errInvalidCredentials):
		return nil, status.Error(codes.InvalidArgument, "invalid credentials format")
	case errors.Is(err, errEmailTaken):
		return nil, status.Error(codes.AlreadyExists, "email already registered")
	case errors.Is(err, errLoginFailed):
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return nil, status.FromContextError(err).Err()
	case err != nil || uid <= 0:
		// 不把请求内容、数据库报错或密码哈希带到 RPC 响应中。
		return nil, status.Error(codes.Internal, "user service failure")
	default:
		return &userv1.Identity{Uid: uid}, nil
	}
}

func runUserServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return errors.New("set WEBOOK_MYSQL_DSN before starting the user server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	repo := &MySQLUserRepository{db: db}
	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, &UserRPCServer{svc: &UserService{repo: repo}})
	listener, err := net.Listen("tcp", envAddress("WEBOOK_USER_LISTEN_ADDR", userRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
