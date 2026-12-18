package main

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed web/*
var dashboardAssets embed.FS

func dashboardHandler() http.Handler {
	files, err := fs.Sub(dashboardAssets, "web")
	if err != nil {
		panic(err)
	}
	return http.FileServer(http.FS(files))
}
