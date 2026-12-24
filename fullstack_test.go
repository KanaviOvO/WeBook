package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReaderJourney(t *testing.T) {
	app, stop, err := demoRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	call := func(method, path, token, body string, want int, out any) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res := httptest.NewRecorder()
		app.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, res.Code, want)
		}
		if out != nil {
			if err := json.Unmarshal(res.Body.Bytes(), &struct {
				Data any `json:"data"`
			}{out}); err != nil {
				t.Fatal(err)
			}
		}
	}
	account := func(name string) loginResponse {
		req := fmt.Sprintf(`{"email":"%s@example.org","password":"reader-test-123"}`, name)
		call("POST", "/users/signup", "", req, 201, nil)
		var session loginResponse
		call("POST", "/users/login", "", req, 200, &session)
		return session
	}
	call(http.MethodGet, "/", "", "", 200, nil)
	const path = "/articles/pub/42"
	const comments = path + "/comments"
	call("GET", comments, "", "", 401, nil)
	u1, u2 := account("alpha"), account("beta")
	a, b := u1.Token, u2.Token
	var article ArticleVO
	call("GET", path, a, "", 200, &article)
	old := article.Interaction.LikeCount
	for i := 0; i < 2; i++ {
		call("POST", "/articles/pub/like", a, `{"id":42,"like":true}`, 204, nil)
	}
	call("GET", path, b, "", 200, &article)
	if article.Interaction.Liked || article.Interaction.LikeCount != old+1 {
		t.Fatal("like not isolated or not idempotent")
	}
	call("POST", "/articles/pub/like", a, `{"id":42,"like":false}`, 204, nil)
	call("GET", comments+"?before=-1", a, "", 400, nil)
	call("GET", "/articles/pub/99999/comments", a, "", 404, nil)
	call("DELETE", comments+"/0", a, "", 400, nil)
	call("POST", comments, a, `{"content":"  "}`, 400, nil)
	call("POST", comments, a, `{"content":"`+strings.Repeat("字", 501)+`"}`, 400, nil)
	call("POST", comments, a, `{"content":"发帖","uid":1}`, 400, nil)
	var parent, reply Comment
	call("POST", comments, a, `{"content":"  你好  "}`, 201, &parent)
	if parent.ID != 1 || parent.Content != "你好" || parent.UID != u1.UID {
		t.Fatal("wrong parent")
	}
	const postReply = `{"content":"收到","reply_to":1}`
	call("POST", "/articles/pub/43/comments", b, postReply, 404, nil)
	call("POST", comments, b, postReply, 201, &reply)
	if reply.ReplyUID != u1.UID || reply.UID != u2.UID {
		t.Fatal("wrong reply target")
	}
	call("DELETE", comments+"/1", b, "", 404, nil)
	call("DELETE", comments+"/1", a, "", 204, nil)
	call("POST", comments, b, postReply, 404, nil)
	var p commentPage
	call("GET", comments, b, "", 200, &p)
	if p.Total != 1 || p.Items[0].ID != reply.ID {
		t.Fatal("parent deletion removed the wrong data")
	}
	for i := 0; i < pageSize; i++ {
		call("POST", comments, b, `{"content":"分页测试"}`, 201, nil)
	}
	var first, last commentPage
	call("GET", comments, b, "", 200, &first)
	call("GET", fmt.Sprintf("%s?before=%d", comments, first.Next), b, "", 200, &last)
	if len(first.Items) != pageSize || len(last.Items) != 1 || last.Items[0].ID != reply.ID || last.Next != 0 {
		t.Fatal("invalid cursor")
	}
	call("POST", "/users/logout", a, "", 204, nil)
	call("GET", comments, a, "", 401, nil)
	call("GET", comments, b, "", 200, nil)
}
