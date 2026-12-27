package main

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed all:ui_dist
var uiDistFS embed.FS

func uiHandler() http.Handler {
	sub, err := fs.Sub(uiDistFS, "ui_dist")
	if err != nil {
		return http.NotFoundHandler()
	}
	return http.StripPrefix("/pool/ui/", http.FileServer(http.FS(sub)))
}
