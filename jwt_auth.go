package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const (
	authenticatedUserKey = "user"
	accessTokenTTL       = 15 * time.Minute
	tokenIssuer          = "webook-rebuild"
)

type UserClaims struct {
	jwt.RegisteredClaims
	UID  int64  `json:"uid"`
	SSID string `json:"ssid"`
}

type sessionStore interface {
	IsRevoked(context.Context, string) (bool, error)
	Revoke(context.Context, string, time.Time) error
}

type JWTAuth struct {
	key      []byte
	sessions sessionStore
}

func readJWTKey() ([]byte, error) {
	key := os.Getenv("WEBOOK_JWT_SECRET")
	if len(key) < 32 {
		return nil, errors.New("WEBOOK_JWT_SECRET must be at least 32 bytes")
	}
	return []byte(key), nil
}

func NewJWTAuth(key []byte, sessions sessionStore) *JWTAuth {
	return &JWTAuth{key: key, sessions: sessions}
}

// 每次登录都创建独立 SSID。退出一个会话不会使同一用户的其他会话失效。
func (a *JWTAuth) issueToken(uid int64) (string, error) {
	if uid <= 0 {
		return "", errors.New("invalid account id")
	}
	var sid [16]byte
	if _, err := rand.Read(sid[:]); err != nil {
		return "", err
	}
	now := time.Now()
	claims := UserClaims{
		UID:  uid,
		SSID: hex.EncodeToString(sid[:]),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    tokenIssuer,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(accessTokenTTL)),
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.key)
}

func (a *JWTAuth) RequireLogin(ctx *gin.Context) {
	scheme, raw, ok := strings.Cut(ctx.GetHeader("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || raw == "" {
		rejectLogin(ctx)
		return
	}

	claims := new(UserClaims)
	token, err := jwt.ParseWithClaims(raw, claims, func(_ *jwt.Token) (any, error) {
		return a.key, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithIssuer(tokenIssuer),
	)
	if err != nil || !token.Valid || claims.UID <= 0 || claims.SSID == "" {
		rejectLogin(ctx)
		return
	}

	revoked, err := a.sessions.IsRevoked(ctx.Request.Context(), claims.SSID)
	if err != nil {
		sessionUnavailable(ctx, err)
		return
	}
	if revoked {
		rejectLogin(ctx)
		return
	}

	ctx.Set(authenticatedUserKey, *claims)
	ctx.Next()
}

func (a *JWTAuth) Logout(ctx *gin.Context) {
	claims := ctx.MustGet(authenticatedUserKey).(UserClaims)
	err := a.sessions.Revoke(ctx.Request.Context(), claims.SSID, claims.ExpiresAt.Time)
	if err != nil {
		sessionUnavailable(ctx, err)
		return
	}
	ctx.Status(http.StatusNoContent)
}

func sessionUnavailable(ctx *gin.Context, err error) {
	log.Printf("redis session store: %v", err)
	ctx.AbortWithStatusJSON(http.StatusServiceUnavailable, Result{
		Code: 8,
		Msg:  "会话服务暂不可用",
	})
}

func rejectLogin(ctx *gin.Context) {
	ctx.Header("WWW-Authenticate", "Bearer")
	ctx.AbortWithStatusJSON(http.StatusUnauthorized, Result{
		Code: 7,
		Msg:  "请先登录",
	})
}
