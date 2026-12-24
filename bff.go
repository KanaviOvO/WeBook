package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"webook-rebuild/api/articlev1"
	"webook-rebuild/api/commentv1"
	"webook-rebuild/api/interactivev1"
	"webook-rebuild/api/userv1"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func runBFF() error {
	key, err := readJWTKey()
	if err != nil {
		return err
	}
	redisAddr := os.Getenv("WEBOOK_REDIS_ADDR")
	if redisAddr == "" {
		return fmt.Errorf("set WEBOOK_REDIS_ADDR before starting the BFF")
	}
	redisClient := redis.NewClient(&redis.Options{
		Addr:                  redisAddr,
		ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()

	sessions := NewRedisSessions(redisClient)
	auth := NewJWTAuth(key, sessions)

	cc, err := grpc.NewClient(envAddress("WEBOOK_ARTICLE_RPC_ADDR", articleRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer cc.Close()

	client := articlev1.NewArticleServiceClient(cc)

	intrCC, err := grpc.NewClient(envAddress("WEBOOK_INTERACTIVE_RPC_ADDR", interactiveRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer intrCC.Close()

	intrClient := interactivev1.NewInteractiveServiceClient(intrCC)
	rankCache := NewRankingCache(redisClient)
	rankHandler := NewRankingHandler(rankCache)
	userCC, err := grpc.NewClient(envAddress("WEBOOK_USER_RPC_ADDR", userRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer userCC.Close()
	users := userv1.NewUserServiceClient(userCC)
	commentCC, err := grpc.NewClient(envAddress("WEBOOK_COMMENT_RPC_ADDR", commentRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer commentCC.Close()
	server := newRouter(client, intrClient, auth, rankHandler, users, commentv1.NewCommentServiceClient(commentCC))
	listener, err := net.Listen("tcp", envAddress("WEBOOK_HTTP_ADDR", "127.0.0.1:18080"))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := shutdownSignal()
	defer stop()
	return serveHTTP(ctx, listener, &http.Server{Handler: server, ReadHeaderTimeout: 5 * time.Second}, shutdownGrace)
}

// newRouter 只组装路由，不开启 HTTP 监听。
func newRouter(client articlev1.ArticleServiceClient, intrClient interactivev1.InteractiveServiceClient, auth *JWTAuth, rankHandler *RankingHandler, users userv1.UserServiceClient, comments commentv1.CommentServiceClient) *gin.Engine {
	h := NewArticleHandler(client, intrClient)

	server := gin.Default()
	mountUI(server)
	articles := server.Group("/articles")
	articles.GET("/ranking", rankHandler.Get)
	pub := articles.Group("/pub")
	pub.GET("/:id", auth.RequireLogin, h.PubDetail)
	pub.POST("/like", auth.RequireLogin, h.Like)
	mountComments(server, auth, comments)
	account := &UserHandler{users: users, auth: auth}
	server.POST("/users/signup", account.Signup)
	server.POST("/users/login", account.Login)
	server.POST("/users/logout", auth.RequireLogin, auth.Logout)
	return server
}

// ArticleHandler 持有文章和互动服务的两个 gRPC 客户端。
type ArticleHandler struct {
	svc     articlev1.ArticleServiceClient
	intrSvc interactivev1.InteractiveServiceClient
	breaker interactionBreaker
}

func NewArticleHandler(svc articlev1.ArticleServiceClient, intrSvc interactivev1.InteractiveServiceClient) *ArticleHandler {
	return &ArticleHandler{svc: svc, intrSvc: intrSvc}
}

func (h *ArticleHandler) PubDetail(ctx *gin.Context) {
	idstr := ctx.Param("id")
	id, err := strconv.ParseInt(idstr, 10, 64)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Result{
			Code: 4,
			Msg:  "id 参数错误",
		})
		return
	}

	uc := ctx.MustGet(authenticatedUserKey).(UserClaims)
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 2*time.Second)
	defer cancel()
	group, groupCtx := errgroup.WithContext(rpcCtx)
	var (
		resp    *articlev1.GetPubByIdResponse
		intr    *interactivev1.GetResponse
		intrErr error
	)

	group.Go(func() error {
		var articleErr error
		resp, articleErr = h.svc.GetPubById(groupCtx, &articlev1.GetPubByIdRequest{Aid: id, Uid: uc.UID})
		return articleErr
	})

	group.Go(func() error {
		intr, intrErr = h.queryInteraction(groupCtx, id, uc.UID)
		// 互动是可选数据。记录错误，但不让它取消正文查询。
		return nil
	})

	err = group.Wait()
	switch {
	case status.Code(err) == codes.Unavailable:
		ctx.JSON(http.StatusServiceUnavailable, Result{Code: 16, Msg: "文章服务暂不可用"})
		return
	case status.Code(err) == codes.NotFound:
		ctx.JSON(http.StatusNotFound, Result{
			Code: 5,
			Msg:  "文章不存在",
		})
		return
	case err != nil:
		log.Printf("get published article RPC: %v", err)
		ctx.JSON(http.StatusInternalServerError, Result{
			Code: 6,
			Msg:  "文章查询失败",
		})
		return
	}

	article := resp.GetArticle()
	data := ArticleVO{
		ID:      article.GetId(),
		Title:   article.GetTitle(),
		Content: article.GetContent(),
	}

	if intrErr != nil {
		log.Printf("get article interaction RPC: %v", intrErr)
		// 互动失败时保留 Interaction 为 nil，不能假装查询结果为零。
		data.DegradedFields = []string{"interaction"}
	} else {
		data.Interaction = &InteractionVO{
			LikeCount: intr.GetLikeCount(),
			Liked:     intr.GetLiked(),
		}
	}

	ctx.JSON(http.StatusOK, Result{Data: data})
}
