package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"
)

func main() {
	log.Print("starting streaming server")
	err := startServer()
	if err != nil {
		log.Fatal(err)
	}
}

func startServer() error {
	port := os.Getenv("PORT")
	if port == "" {
		port = "4000"
	}
	host := os.Getenv("HOST")
	if host == "" {
		host = "localhost"
	}
	log.Printf("listening on %s:%s", host, port)
	l, err := net.Listen("tcp", host+":"+port)
	if err != nil {
		return err
	}

	ss := newStreamingServer()
	s := &http.Server{
		Handler:      ss,
		ReadTimeout:  time.Second * 10,
		WriteTimeout: time.Second * 10,
	}
	errc := make(chan error, 1)
	go func() {
		errc <- s.Serve(l)
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt)
	select {
	case err := <-errc:
		log.Printf("failed to serve: %v", err)
	case sig := <-sigs:
		log.Printf("terminating: %v", sig)
		ss.cleanup()
		ss.terminate <- struct{}{}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	return s.Shutdown(ctx)
}
