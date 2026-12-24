package main

import (
	"embed"
	"github.com/gin-gonic/gin"
	"io/fs"
	"net/http"
)

//go:embed frontend/dist
var frontend embed.FS

func mountUI(r *gin.Engine) {
	dist, err := fs.Sub(frontend, "frontend/dist")
	if err != nil {
		panic(err)
	}
	assets, err := fs.Sub(dist, "assets")
	if err != nil {
		panic(err)
	}
	r.StaticFS("/assets", http.FS(assets))
	r.GET("/", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.FileFromFS("/", http.FS(dist))
	})
}
