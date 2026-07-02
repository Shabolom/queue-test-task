package queueHttp

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Broker interface {
	Put(name, msg string)
	Get(ctx context.Context, name string, timeout time.Duration, hasTimeout bool) (string, bool)
}

type QueueHandler struct {
	broker Broker
}

func New(broker Broker) *QueueHandler {
	return &QueueHandler{
		broker: broker,
	}
}

func (h *QueueHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fmt.Printf("[HTTP] %s %s rawQuery=%q\n",
		r.Method,
		r.URL.Path,
		r.URL.RawQuery,
	)

	name := strings.Trim(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		h.put(w, r, name)

	case http.MethodGet:
		h.get(w, r, name)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (h *QueueHandler) put(w http.ResponseWriter, r *http.Request, name string) {
	v, ok := r.URL.Query()["v"]
	if !ok || len(v) == 0 || v[0] == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	h.broker.Put(name, v[0])
	w.WriteHeader(http.StatusOK)
}

func (h *QueueHandler) get(w http.ResponseWriter, r *http.Request, name string) {
	timeout, hasTimeout, err := parseTimeout(r)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	msg, ok := h.broker.Get(r.Context(), name, timeout, hasTimeout)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	_, _ = w.Write([]byte(msg))
}

func parseTimeout(r *http.Request) (time.Duration, bool, error) {
	raw := r.URL.Query().Get("timeout")
	if raw == "" {
		return 0, false, nil
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds < 0 {
		return 0, false, fmt.Errorf("invalid timeout")
	}

	return time.Duration(seconds) * time.Second, true, nil
}
