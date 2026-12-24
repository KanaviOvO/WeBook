package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"webook-rebuild/api/interactivev1"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ArticleLikeRequest struct {
	ID   int64 `json:"id"`
	Like *bool `json:"like"`
}

func (h *ArticleHandler) Like(ctx *gin.Context) {
	var req ArticleLikeRequest
	if err := ctx.ShouldBindJSON(&req); err != nil || req.ID <= 0 || req.Like == nil {
		ctx.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "点赞参数错误"})
		return
	}

	uc := ctx.MustGet(authenticatedUserKey).(UserClaims)
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 2*time.Second)
	defer cancel()

	_, err := h.intrSvc.SetLike(rpcCtx, &interactivev1.SetLikeRequest{
		ArticleId: req.ID,
		Uid:       uc.UID,
		Like:      *req.Like,
	})
	switch status.Code(err) {
	case codes.OK:
		ctx.Status(http.StatusNoContent)
	case codes.NotFound:
		ctx.JSON(http.StatusNotFound, Result{Code: 5, Msg: "文章不存在"})
	default:
		log.Printf("set article like RPC: %v", err)
		ctx.JSON(http.StatusInternalServerError, Result{Code: 10, Msg: "点赞操作失败"})
	}
}
