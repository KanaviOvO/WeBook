package main

import (
	"log"
	"os"
)

const userRPCAddr = "127.0.0.1:19092"
const articleRPCAddr = "127.0.0.1:19090"
const interactiveRPCAddr = "127.0.0.1:19091"
const commentRPCAddr = "127.0.0.1:19093"
const usage = "usage: go run . [demo|user|article|interactive|comment|bff|read-counter|rank-refresh] or go run . dev-token UID"

// Result 是 HTTP 响应的统一外壳，沿用原版的字段名。
type Result struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data any    `json:"data"`
}

// ArticleVO 包含必需的正文和可选的互动数据。
type ArticleVO struct {
	ID             int64          `json:"id"`
	Title          string         `json:"title"`
	Content        string         `json:"content"`
	Interaction    *InteractionVO `json:"interaction"`
	DegradedFields []string       `json:"degraded_fields,omitempty"`
}

type InteractionVO struct {
	LikeCount int64 `json:"like_count"`
	Liked     bool  `json:"liked"`
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "dev-token" {
		if err := runDevToken(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		return
	}

	if len(os.Args) != 2 {
		log.Fatal(usage)
	}
	var err error
	switch os.Args[1] {
	case "demo":
		err = runDemo()
	case "user":
		err = runUserServer()
	case "article":
		err = runArticleServer()
	case "interactive":
		err = runInteractiveServer()
	case "comment":
		err = runCommentServer()
	case "read-counter":
		err = runReadCounter()
	case "rank-refresh":
		err = runRankRefresh()
	case "bff":
		err = runBFF()
	default:
		log.Fatal(usage)
	}
	if err != nil {
		log.Fatal(err)
	}
}
