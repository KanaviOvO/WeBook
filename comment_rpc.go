package main

import (
	"context"
	"errors"
	"net"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"webook-rebuild/api/commentv1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var validCommentKey = regexp.MustCompile(`^[A-Za-z0-9_-]{16,80}$`)

type CommentRPCServer struct {
	commentv1.UnimplementedCommentServiceServer
	store commentStore
}

func commentProto(c Comment) *commentv1.Comment {
	return &commentv1.Comment{
		Id: c.ID, ArticleId: c.ArticleID, Uid: c.UID, Content: c.Content,
		ReplyTo: c.ReplyTo, ReplyUid: c.ReplyUID, CreatedMs: c.Created,
	}
}

func commentRPCError(err error) error {
	switch {
	case errors.Is(err, errCommentConflict):
		return status.Error(codes.AlreadyExists, "comment key reused with a different payload")
	case errors.Is(err, errCommentGone):
		return status.Error(codes.FailedPrecondition, "original comment deleted")
	case errors.Is(err, errCommentTarget):
		// 不区分资源不存在与非本人删除，保持原 HTTP 语义。
		return status.Error(codes.NotFound, "comment target not found")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, "comment storage failure")
	}
}

func (s *CommentRPCServer) List(ctx context.Context, req *commentv1.ListRequest) (*commentv1.ListResponse, error) {
	if req.GetArticleId() <= 0 || req.GetBefore() < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid article or cursor")
	}
	page, err := s.store.List(ctx, req.ArticleId, req.Before)
	if err != nil {
		return nil, commentRPCError(err)
	}
	out := &commentv1.ListResponse{Total: int64(page.Total), Next: page.Next}
	for _, item := range page.Items {
		out.Items = append(out.Items, commentProto(item))
	}
	return out, nil
}

func (s *CommentRPCServer) Create(ctx context.Context, req *commentv1.CreateRequest) (*commentv1.Comment, error) {
	content := strings.TrimSpace(req.GetContent())
	if req.GetArticleId() <= 0 || req.GetUid() <= 0 || req.GetReplyTo() < 0 ||
		(req.GetRequestKey() != "" && !validCommentKey.MatchString(req.GetRequestKey())) ||
		content == "" || utf8.RuneCountInString(content) > 500 {
		return nil, status.Error(codes.InvalidArgument, "invalid comment")
	}
	item, err := s.store.Add(ctx, Comment{
		ArticleID: req.ArticleId, UID: req.Uid, ReplyTo: req.ReplyTo,
		Content: content, Created: time.Now().UnixMilli(), requestKey: req.RequestKey,
	})
	if err != nil {
		return nil, commentRPCError(err)
	}
	return commentProto(item), nil
}

func (s *CommentRPCServer) Delete(ctx context.Context, req *commentv1.DeleteRequest) (*commentv1.DeleteResponse, error) {
	if req.GetArticleId() <= 0 || req.GetUid() <= 0 || req.GetCommentId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid comment identifiers")
	}
	if err := s.store.Remove(ctx, req.ArticleId, req.Uid, req.CommentId); err != nil {
		return nil, commentRPCError(err)
	}
	return &commentv1.DeleteResponse{}, nil
}

func runCommentServer() error {
	dsn := os.Getenv("WEBOOK_MYSQL_DSN")
	if dsn == "" {
		return errors.New("set WEBOOK_MYSQL_DSN before starting the comment server")
	}
	db, err := openMySQL(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	listener, err := net.Listen("tcp", envAddress("WEBOOK_COMMENT_LISTEN_ADDR", commentRPCAddr))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveComments(ctx, listener, sqlComments{db: db})
}

func serveComments(ctx context.Context, listener net.Listener, store commentStore) error {
	server := grpc.NewServer()
	commentv1.RegisterCommentServiceServer(server, &CommentRPCServer{store: store})
	return serveGRPC(ctx, listener, server, shutdownGrace)
}
