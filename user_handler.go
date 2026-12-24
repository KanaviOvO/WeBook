package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"webook-rebuild/api/userv1"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UserHandler struct {
	users userv1.UserServiceClient
	auth  *JWTAuth
}

type loginResponse struct {
	UID       int64  `json:"uid"`
	Token     string `json:"token"`
	ExpiresIn int64  `json:"expires_in"`
}

func readCredentials(ctx *gin.Context) (*userv1.Credentials, bool) {
	var input struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	// 只接受一份 JSON，且不接受用户提交 uid、ssid 等额外身份字段。
	body := http.MaxBytesReader(ctx.Writer, ctx.Request.Body, 4096)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		ctx.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "请提交包含 email 和 password 的 JSON"})
		return nil, false
	}
	return &userv1.Credentials{Email: input.Email, Password: input.Password}, true
}

func (h *UserHandler) Signup(ctx *gin.Context) {
	req, ok := readCredentials(ctx)
	if !ok {
		return
	}
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 3*time.Second)
	defer cancel()
	user, err := h.users.Signup(rpcCtx, req)
	if err != nil || user.GetUid() <= 0 {
		accountError(ctx, err)
		return
	}
	ctx.JSON(http.StatusCreated, Result{Data: gin.H{"uid": user.GetUid()}})
}

func (h *UserHandler) Login(ctx *gin.Context) {
	ctx.Header("Cache-Control", "no-store")
	req, ok := readCredentials(ctx)
	if !ok {
		return
	}
	rpcCtx, cancel := context.WithTimeout(ctx.Request.Context(), 3*time.Second)
	defer cancel()
	user, err := h.users.Login(rpcCtx, req)
	if err != nil || user.GetUid() <= 0 {
		accountError(ctx, err)
		return
	}

	// 登录成功后签发独立会话；后续仍走 RequireLogin 和原有 Redis 退出逻辑。
	token, err := h.auth.issueToken(user.GetUid())
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, Result{Code: 15, Msg: "登录凭证签发失败"})
		return
	}
	ctx.JSON(http.StatusOK, Result{Data: loginResponse{
		UID: user.GetUid(), Token: token, ExpiresIn: int64(accessTokenTTL / time.Second),
	}})
}

func accountError(ctx *gin.Context, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		ctx.JSON(http.StatusBadRequest, Result{Code: 4, Msg: "请检查邮箱和密码格式；注册密码至少 8 个字符，最多 72 字节"})
	case codes.AlreadyExists:
		ctx.JSON(http.StatusConflict, Result{Code: 12, Msg: "邮箱已注册"})
	case codes.Unauthenticated:
		ctx.JSON(http.StatusUnauthorized, Result{Code: 13, Msg: "邮箱或密码错误"})
	default:
		ctx.JSON(http.StatusServiceUnavailable, Result{Code: 14, Msg: "用户服务暂不可用"})
	}
}
