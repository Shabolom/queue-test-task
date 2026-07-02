package main

import (
	"flag"
	"net/http"
	queueHttp "queue-test-proj/internal/handler"
	"queue-test-proj/internal/router"
	"queue-test-proj/internal/service/broker"
)

func main() {
	port := flag.String("port", "8080", "server port")
	flag.Parse()

	brokerService := broker.New()
	queueHandler := queueHttp.New(brokerService)

	mux := router.New(queueHandler)

	if err := http.ListenAndServe(":"+*port, mux); err != nil {
		panic(err)
	}
}
