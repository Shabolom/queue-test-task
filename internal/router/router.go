package router

import "net/http"

func New(queueHandler http.Handler) http.Handler {
	mux := http.NewServeMux()

	mux.Handle("/", queueHandler)

	return mux
}
