package main

import (
	_ "embed"
	"io"
	"net/http"
)

//go:embed "index.html"
var appleGameHTML []byte

func handleAppleGame(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/play" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, string(appleGameHTML))
}
