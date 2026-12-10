package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"idservice/server"
)

func main() {
	defaultAddr := envOrDefault("IDSERVICE_ADDR", ":9090")
	defaultShutdown := envDurationOrDefault("IDSERVICE_SHUTDOWN_TIMEOUT", 10*time.Second)

	addr := flag.String("addr", defaultAddr, "gRPC listen address (env: IDSERVICE_ADDR)")
	workerIDFlag := flag.String("worker-id", "", "worker ID in [1, 4] (env: IDSERVICE_WORKER_ID, fallback: POD_NAME suffix 1..4)")
	shutdownTimeout := flag.Duration("shutdown-timeout", defaultShutdown, "graceful shutdown timeout (env: IDSERVICE_SHUTDOWN_TIMEOUT)")
	flag.Parse()

	workerID, err := resolveWorkerID(*workerIDFlag, os.Getenv("IDSERVICE_WORKER_ID"), os.Getenv("POD_NAME"))
	if err != nil {
		log.Fatalf("resolve worker_id failed: %v", err)
	}

	gen, err := server.NewGenerator(workerID)
	if err != nil {
		log.Fatalf("init generator failed: %v", err)
	}

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s failed: %v", *addr, err)
	}

	gs := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	server.NewGRPCServer(gen).Register(gs)

	errCh := make(chan error, 1)
	go func() {
		log.Printf("idservice started: addr=%s worker_id=%d warmup=%s", *addr, workerID, server.DefaultWarmupDuration)
		if serveErr := gs.Serve(lis); serveErr != nil {
			errCh <- serveErr
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down gracefully...", sig)
		done := make(chan struct{})
		go func() {
			gs.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
			log.Println("idservice stopped gracefully")
		case <-time.After(*shutdownTimeout):
			log.Printf("graceful shutdown timed out after %s, forcing stop", *shutdownTimeout)
			gs.Stop()
		}
	case serveErr := <-errCh:
		log.Fatalf("gRPC server error: %v", serveErr)
	}
}

// resolveWorkerID 按优先级解析 worker_id：命令行参数 > IDSERVICE_WORKER_ID > POD_NAME（ordinal + 1）。
func resolveWorkerID(flagVal, envVal, podName string) (int64, error) {
	if flagVal != "" {
		return parseStrictWorkerID(flagVal, "-worker-id")
	}
	if envVal != "" {
		return parseStrictWorkerID(envVal, "IDSERVICE_WORKER_ID")
	}
	if podName != "" {
		return parseWorkerIDFromPodName(podName)
	}
	return 0, fmt.Errorf("worker-id is required: set -worker-id, IDSERVICE_WORKER_ID, or POD_NAME (valid worker_id: %d..%d)", server.MinWorkerID, server.MaxWorkerID)
}

func parseStrictWorkerID(raw, source string) (int64, error) {
	id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", source, raw, err)
	}
	if id < server.MinWorkerID || id > server.MaxWorkerID {
		return 0, fmt.Errorf("%s=%d out of range [%d, %d]", source, id, server.MinWorkerID, server.MaxWorkerID)
	}
	return id, nil
}

// parseWorkerIDFromPodName 从 StatefulSet Pod 名称（如 idservice-1 ~ idservice-4）直接解析 worker_id（1 ~ 4）。
func parseWorkerIDFromPodName(podName string) (int64, error) {
	idx := strings.LastIndex(podName, "-")
	if idx < 0 || idx == len(podName)-1 {
		return 0, fmt.Errorf("invalid POD_NAME %q: expected <name>-<id>", podName)
	}
	workerID, err := strconv.ParseInt(podName[idx+1:], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid suffix in POD_NAME %q", podName)
	}
	if workerID < server.MinWorkerID || workerID > server.MaxWorkerID {
		return 0, fmt.Errorf("POD_NAME %q parsed worker_id=%d, out of range [%d, %d]", podName, workerID, server.MinWorkerID, server.MaxWorkerID)
	}
	return workerID, nil
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid %s=%q, using default %s: %v\n", key, v, fallback, err)
		return fallback
	}
	return d
}
