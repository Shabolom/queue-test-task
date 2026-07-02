package main

import (
	"flag"
	"fmt"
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

	fmt.Printf("[START] listen port=%s\n", *port)

	if err := http.ListenAndServe(":"+*port, mux); err != nil {
		panic(err)
	}
}
