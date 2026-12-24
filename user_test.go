package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"webook-rebuild/api/userv1"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testAccountStore struct {
	email     string
	hash      []byte
	lookupErr error
}

func (s *testAccountStore) Create(_ context.Context, email string, hash []byte) (int64, error) {
	if email == s.email {
		return 0, errEmailTaken
	}
	s.email, s.hash = email, hash
	return 1000000, nil
}

func (s *testAccountStore) Lookup(_ context.Context, email string) (int64, []byte, error) {
	if s.lookupErr != nil {
		return 0, nil, s.lookupErr
	}
	if email != s.email {
		return 0, nil, errUserMissing
	}
	return 1000000, s.hash, nil
}

func TestAccountSignupLogin(t *testing.T) {
	ctx := context.Background()
	store := &testAccountStore{}
	svc := &UserService{repo: store}
	const password = "  测试 passphrase  "
	id, err := svc.Signup(ctx, "  Reader@Example.COM ", password)
	if err != nil || id != 1000000 || store.email != "reader@example.com" {
		t.Fatal("registration or normalization failed")
	}
	if bytes.Equal(store.hash, []byte(password)) || bcrypt.CompareHashAndPassword(store.hash, []byte(password)) != nil {
		t.Fatal("expected bcrypt storage")
	}
	if got, err := svc.Login(ctx, "READER@example.com", password); got != id || err != nil {
		t.Fatalf("login uid=%d err=%v", got, err)
	}
	if _, err := svc.Login(ctx, store.email, strings.TrimSpace(password)); !errors.Is(err, errLoginFailed) {
		t.Fatal("password whitespace should be significant")
	}
	if _, err := svc.Login(ctx, "nobody@example.com", password); !errors.Is(err, errLoginFailed) {
		t.Fatal("unknown email must have the same public result as a mismatch")
	}
	store.lookupErr = errors.New("test database unavailable")
	if _, err := svc.Login(ctx, store.email, password); !errors.Is(err, store.lookupErr) {
		t.Fatal("storage errors must not be treated as a password mismatch")
	}
}

func TestAccountValidation(t *testing.T) {
	svc := &UserService{repo: &testAccountStore{}}
	for _, c := range []struct{ email, password string }{
		{"not-an-email", "validpass"},
		{"Reader <reader@example.com>", "validpass"},
		{"reader@example.com", "short"},
		{"reader@example.com", "        "},
		{"reader@example.com", strings.Repeat("密", 25)},
	} {
		if _, err := svc.Signup(context.Background(), c.email, c.password); !errors.Is(err, errInvalidCredentials) {
			t.Fatalf("invalid input accepted: %v", err)
		}
	}
	if _, err := normalizeAccount("reader@example.com", strings.Repeat("密", 24)); err != nil {
		t.Fatal("72-byte password rejected")
	}
}

type accountClientStub struct {
	userv1.UserServiceClient
	err error
}

func (s accountClientStub) Login(context.Context, *userv1.Credentials, ...grpc.CallOption) (*userv1.Identity, error) {
	return &userv1.Identity{Uid: 1000000}, s.err
}

func TestAccountLoginHTTP(t *testing.T) {
	key := bytes.Repeat([]byte("x"), 32)
	const valid = `{"email":"reader@example.com","password":"testing-123"}`
	for _, tc := range []struct {
		name string
		body string
		err  error
		code int
	}{
		{"valid", valid, nil, 200},
		{"bad json", "{", nil, 400},
		{"extra body", valid + valid, nil, 400},
		{"extra field", `{"email":"reader@example.com","password":"testing-123","uid":7}`, nil, 400},
		{"rpc unavailable", valid, status.Error(codes.Unavailable, "test"), 503},
		{"wrong credentials", valid, status.Error(codes.Unauthenticated, "test"), 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := newRouter(nil, nil, NewJWTAuth(key, nil), &RankingHandler{}, accountClientStub{err: tc.err}, nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/users/login", strings.NewReader(tc.body)))
			if rec.Code != tc.code || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("got status=%d", rec.Code)
			}
			var res struct {
				Data *loginResponse `json:"data"`
			}
			if json.Unmarshal(rec.Body.Bytes(), &res) != nil {
				t.Fatal("expected JSON")
			}
			if tc.code != 200 {
				if res.Data != nil {
					t.Fatal("unexpected login data on failure")
				}
				return
			}
			if res.Data == nil || res.Data.ExpiresIn != 900 || res.Data.UID != 1000000 {
				t.Fatal("wrong login response")
			}
			claims := &UserClaims{}
			token, err := jwt.ParseWithClaims(res.Data.Token, claims, func(*jwt.Token) (any, error) { return key, nil },
				jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(tokenIssuer), jwt.WithExpirationRequired())
			if err != nil || !token.Valid || claims.UID != res.Data.UID || len(claims.SSID) != 32 ||
				claims.IssuedAt == nil || claims.ExpiresAt.Sub(claims.IssuedAt.Time) != accessTokenTTL {
				t.Fatal("login did not issue the expected session")
			}
		})
	}
}
