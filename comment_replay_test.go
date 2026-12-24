package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConcurrentCommentReplay(t *testing.T) {
	checkCommentReplay(t, &demoComments{library: newDemoStore().articles})
}

// Same contract for the memory implementation and the opt-in isolated MySQL test.
func checkCommentReplay(t *testing.T, store commentStore) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const n = 24
	start := make(chan struct{})
	type outcome struct {
		c   Comment
		err error
	}
	out := make(chan outcome, n)
	op := Comment{ArticleID: 44, UID: 1, Content: "网络抖动", requestKey: "request-group-0001"}
	page, err := store.List(ctx, op.ArticleID, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		go func(stamp int64) {
			<-start
			req := op
			req.Created = stamp
			c, err := store.Add(ctx, req)
			out <- outcome{c, err}
		}(int64(i + 1))
	}
	close(start)
	var first Comment
	for i := 0; i < n; i++ {
		r := <-out
		if r.err != nil {
			t.Fatal(r.err)
		}
		if i == 0 {
			first = r.c
		}
		if r.c != first || r.c.ID <= 0 || r.c.requestKey != "" {
			t.Fatalf("unexpected reply %+v; first %+v", r.c, first)
		}
	}
	after, err := store.List(ctx, op.ArticleID, 0)
	if err != nil || after.Total != page.Total+1 {
		t.Fatalf("expected one commit, got %d: %v", after.Total-page.Total, err)
	}
	t.Logf("%d concurrent submissions: one committed row; all returned the same ID and timestamp", n)
	for _, change := range []func(*Comment){
		func(c *Comment) { c.ArticleID = 42 },
		func(c *Comment) { c.Content += "!" },
		func(c *Comment) { c.ReplyTo = first.ID },
	} {
		c := op
		change(&c)
		if _, err := store.Add(ctx, c); !errors.Is(err, errCommentConflict) {
			t.Fatalf("key reuse: %v", err)
		}
	}
	// A failed validation must not reserve the key. Another user can reuse
	// the same value, and can recover a reply after its parent disappeared.
	reply := op
	reply.UID, reply.ReplyTo, reply.ArticleID = 2, first.ID, 42
	if _, err = store.Add(ctx, reply); !errors.Is(err, errCommentTarget) {
		t.Fatalf("foreign parent: %v", err)
	}
	reply.ArticleID = 44
	child, err := store.Add(ctx, reply)
	if err != nil || child.ID == first.ID || child.ReplyUID != 1 {
		t.Fatalf("uid isolation %v: %+v", err, child)
	}
	if err = store.Remove(ctx, 44, 1, first.ID); err != nil {
		t.Fatal(err)
	}
	if old, err := store.Add(ctx, op); !errors.Is(err, errCommentGone) || old.Content != "" {
		t.Fatalf("erased post leaked or resurrected: %+v %v", old, err)
	}
	if got, err := store.Add(ctx, reply); err != nil || got != child {
		t.Fatalf("reply changed: %+v %v", got, err)
	}
	op.requestKey = "request-group-0002"
	if got, err := store.Add(ctx, op); err != nil || got.ID == first.ID {
		t.Fatalf("new intent: %+v %v", got, err)
	}
}

func TestCommentResponseLossThroughBFF(t *testing.T) {
	app, stop, err := demoRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	token := ""
	call := func(path, body string, want int, keys ...string) []byte {
		t.Helper()
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		for _, v := range keys {
			req.Header.Add("Idempotency-Key", v)
		}
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("got HTTP %d, expected %d, body: %s", rec.Code, want, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	const account = `{"email":"lost@example.org","password":"test-pass-1234"}`
	call("/users/signup", account, 201)
	var login struct{ Data loginResponse }
	if err = json.Unmarshal(call("/users/login", account, 200), &login); err != nil {
		t.Fatal(err)
	}
	token = login.Data.Token
	const path = "/articles/pub/42/comments"
	const key = "browser-intent-0001"
	for _, k := range []string{"", "short", "bad key with spaces", strings.Repeat("a", 81)} {
		call(path, `{"content":"hi"}`, 400, k)
	}
	call(path, `{"content":"hi"}`, 400, key, key)
	first := call(path, `{"content":"  hi  "}`, 201, key)
	retry := call(path, `{"content":"hi"}`, 201, key)
	if string(first) != string(retry) || strings.Contains(string(first), key) {
		t.Fatalf("unexpected replay: %s / %s", first, retry)
	}
	call(path, `{"content":"another"}`, 409, key)
	req := httptest.NewRequest("DELETE", path+"/1", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != 204 {
		t.Fatal(rec.Code)
	}
	call(path, `{"content":"hi"}`, 410, key)
}
