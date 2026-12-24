package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

type RankingView struct {
	RankingSnapshot
	Stale bool `json:"stale"`
}

type RankingHandler struct {
	cache interface {
		Load(context.Context) (RankingSnapshot, error)
	}
	local LocalRankingSnapshot
}

func NewRankingHandler(cache *RankingCache) *RankingHandler {
	return &RankingHandler{cache: cache}
}

func (h *RankingHandler) Get(ctx *gin.Context) {
	loadCtx, cancel := context.WithTimeout(ctx.Request.Context(), 250*time.Millisecond)
	defer cancel()
	snapshot, err := h.cache.Load(loadCtx)
	if err == nil {
		h.local.Remember(snapshot)
		ctx.JSON(http.StatusOK, Result{Data: RankingView{RankingSnapshot: snapshot}})
		return
	}

	if !errors.Is(err, redis.Nil) {
		log.Printf("load article ranking: %v", err)
	}
	if last, ok := h.local.Load(time.Now()); ok {
		ctx.JSON(http.StatusOK, Result{Data: RankingView{RankingSnapshot: last, Stale: true}})
		return
	}
	ctx.JSON(http.StatusServiceUnavailable, Result{Code: 11, Msg: "热榜暂不可用"})
}
