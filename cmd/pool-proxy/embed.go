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

func faviconHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := fs.ReadFile(uiDistFS, "ui_dist/favicon.ico")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "image/x-icon")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		_, _ = w.Write(data)
	}
}
