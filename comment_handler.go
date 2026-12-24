package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"webook-rebuild/api/commentv1"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 保留原来的 HTTP 契约，尤其是空列表 []、next:0 和可选的回复字段。
func commentView(v *commentv1.Comment) Comment {
	return Comment{
		ID: v.Id, ArticleID: v.ArticleId, UID: v.Uid, Content: v.Content,
		ReplyTo: v.ReplyTo, ReplyUID: v.ReplyUid, Created: v.CreatedMs,
	}
}

func badComment(c *gin.Context) {
	c.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "请检查评论参数，内容须为 1 至 500 字"})
}

func commentHTTPError(c *gin.Context, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		badComment(c)
	case codes.NotFound:
		c.JSON(http.StatusNotFound, Result{Code: 19, Msg: "文章或评论不存在，或无权操作"})
	case codes.AlreadyExists:
		c.JSON(http.StatusConflict, Result{Code: 20, Msg: "本次操作已用于其他评论，请先刷新确认"})
	case codes.FailedPrecondition:
		c.JSON(http.StatusGone, Result{Code: 21, Msg: "该评论已删除，未重复发布"})
	default:
		c.JSON(http.StatusServiceUnavailable, Result{Code: 18, Msg: "评论服务暂不可用"})
	}
}

func mountComments(r *gin.Engine, auth *JWTAuth, client commentv1.CommentServiceClient) {
	group := r.Group("/articles/pub/:id/comments", auth.RequireLogin)
	handler := func(c *gin.Context) {
		aid, err := strconv.ParseInt(c.Param("id"), 10, 64)
		if err != nil || aid <= 0 {
			badComment(c)
			return
		}
		uid := c.MustGet(authenticatedUserKey).(UserClaims).UID
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		switch c.Request.Method {
		case http.MethodGet:
			before, err := strconv.ParseInt(c.DefaultQuery("before", "0"), 10, 64)
			if err != nil {
				badComment(c)
				return
			}
			resp, err := client.List(ctx, &commentv1.ListRequest{ArticleId: aid, Before: before})
			if err != nil {
				commentHTTPError(c, err)
				return
			}
			page := commentPage{Items: make([]Comment, 0, len(resp.Items)), Total: int(resp.Total), Next: resp.Next}
			for _, item := range resp.Items {
				page.Items = append(page.Items, commentView(item))
			}
			c.JSON(http.StatusOK, Result{Data: page})
		case http.MethodPost:
			var input struct {
				Content string `json:"content"`
				ReplyTo int64  `json:"reply_to"`
			}
			decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 8192))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
				badComment(c)
				return
			}
			keys := c.Request.Header.Values("Idempotency-Key")
			if len(keys) > 1 || (len(keys) == 1 && !validCommentKey.MatchString(keys[0])) {
				c.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "评论请求标识格式不正确"})
				return
			}
			resp, err := client.Create(ctx, &commentv1.CreateRequest{
				ArticleId: aid, Uid: uid, Content: input.Content, ReplyTo: input.ReplyTo,
				RequestKey: c.GetHeader("Idempotency-Key"),
			})
			if err != nil {
				commentHTTPError(c, err)
				return
			}
			c.JSON(http.StatusCreated, Result{Data: commentView(resp)})
		case http.MethodDelete:
			id, err := strconv.ParseInt(c.Param("cid"), 10, 64)
			if err != nil {
				badComment(c)
				return
			}
			_, err = client.Delete(ctx, &commentv1.DeleteRequest{ArticleId: aid, Uid: uid, CommentId: id})
			if err != nil {
				commentHTTPError(c, err)
				return
			}
			c.Status(http.StatusNoContent)
		}
	}
	group.GET("", handler)
	group.POST("", handler)
	group.DELETE("/:cid", handler)
}
