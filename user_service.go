package main

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/bcrypt"
)

var (
	errInvalidCredentials = errors.New("invalid email or password format")
	errLoginFailed        = errors.New("email or password incorrect")
)

type UserService struct {
	repo UserRepository
}

// 本项目把邮箱当作不区分大小写的账号，只接受单个 ASCII 邮箱，不接受显示名。
// 密码不 Trim、不转换大小写。bcrypt 的长度上限按字节计算。
func normalizeAccount(email, password string) (string, error) {
	email = strings.TrimSpace(email)
	if len(email) > 254 || len(password) == 0 || len(password) > 72 || !utf8.ValidString(password) {
		return "", errInvalidCredentials
	}
	for _, c := range email {
		if c <= ' ' || c >= 127 {
			return "", errInvalidCredentials
		}
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email {
		return "", errInvalidCredentials
	}
	return strings.ToLower(email), nil
}

func (s *UserService) Signup(ctx context.Context, email, password string) (int64, error) {
	email, err := normalizeAccount(email, password)
	if err != nil || utf8.RuneCountInString(password) < 8 || strings.TrimSpace(password) == "" {
		return 0, errInvalidCredentials
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return 0, err
	}
	return s.repo.Create(ctx, email, hash)
}

func (s *UserService) Login(ctx context.Context, email, password string) (int64, error) {
	email, err := normalizeAccount(email, password)
	if err != nil {
		return 0, err
	}
	uid, hash, err := s.repo.Lookup(ctx, email)
	if errors.Is(err, errUserMissing) {
		return 0, errLoginFailed
	}
	if err != nil {
		return 0, err
	}
	if err := bcrypt.CompareHashAndPassword(hash, []byte(password)); err != nil {
		if errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
			return 0, errLoginFailed
		}
		return 0, err
	}
	return uid, nil
}
