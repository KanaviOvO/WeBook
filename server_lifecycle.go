package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
)

const shutdownGrace = 5 * time.Second

func envAddress(name, fallback string) string {
	if addr := os.Getenv(name); addr != "" {
		return addr
	}
	return fallback
}

func shutdownSignal() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func serveHTTP(ctx context.Context, listener net.Listener, server *http.Server, grace time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}

	// 信号的 ctx 已取消，排空需要独立的时间预算。
	drain, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		log.Printf("HTTP graceful shutdown: %v; closing connections", err)
		_ = server.Close()
	}
	if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func serveGRPC(ctx context.Context, listener net.Listener, server *grpc.Server, grace time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	select {
	case err := <-done:
		server.Stop()
		return err
	case <-ctx.Done():
	}

	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		log.Print("gRPC graceful shutdown timed out; closing transports")
		server.Stop()
	}

	// 如果信号抢在 Serve 之前到达，Serve 可能报告服务器已经停止。
	if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}
