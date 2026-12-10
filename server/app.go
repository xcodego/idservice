package server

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
)

const (
	DefaultAddr           = ":9212"
	DefaultWorkerID int64 = 1
	DefaultShutdown       = 10 * time.Second
)

// Config 描述服务端运行配置。
type Config struct {
	Addr            string
	WorkerID        int64
	ShutdownTimeout time.Duration
}

// LoadConfig 从命令行参数与环境变量加载配置。
func LoadConfig() (Config, error) {
	defaultAddr := envOrDefault("IDSERVICE_ADDR", DefaultAddr)
	defaultShutdown := envDurationOrDefault("IDSERVICE_SHUTDOWN_TIMEOUT", DefaultShutdown)

	addr := flag.String("addr", defaultAddr, "gRPC listen address (env: IDSERVICE_ADDR)")
	workerIDFlag := flag.String("worker-id", "", "worker ID in [1, 4] (env: IDSERVICE_WORKER_ID, fallback: POD_NAME suffix 1..4, default: 1)")
	shutdownTimeout := flag.Duration("shutdown-timeout", defaultShutdown, "graceful shutdown timeout (env: IDSERVICE_SHUTDOWN_TIMEOUT)")
	flag.Parse()

	workerID, err := resolveWorkerID(*workerIDFlag, os.Getenv("IDSERVICE_WORKER_ID"), os.Getenv("POD_NAME"))
	if err != nil {
		return Config{}, fmt.Errorf("resolve worker_id: %w", err)
	}

	return Config{
		Addr:            *addr,
		WorkerID:        workerID,
		ShutdownTimeout: *shutdownTimeout,
	}, nil
}

// Run 启动 gRPC 发号服务，并阻塞直到收到退出信号或服务异常。
func Run(cfg Config) error {
	gen, err := NewGenerator(cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("init generator: %w", err)
	}

	lis, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Addr, err)
	}

	gs := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	NewGRPCServer(gen).Register(gs)

	errCh := make(chan error, 1)
	go func() {
		log.Printf("idservice started: addr=%s worker_id=%d warmup=%s", cfg.Addr, cfg.WorkerID, DefaultWarmupDuration)
		if serveErr := gs.Serve(lis); serveErr != nil {
			errCh <- serveErr
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down gracefully...", sig)
		gracefulStop(gs, cfg.ShutdownTimeout)
		return nil
	case serveErr := <-errCh:
		return fmt.Errorf("gRPC server: %w", serveErr)
	}
}

func gracefulStop(gs *grpc.Server, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		log.Println("idservice stopped gracefully")
	case <-time.After(timeout):
		log.Printf("graceful shutdown timed out after %s, forcing stop", timeout)
		gs.Stop()
	}
}

// resolveWorkerID 按优先级解析 worker_id：命令行参数 > IDSERVICE_WORKER_ID > POD_NAME（suffix 1..4）> 默认值 1。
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
	return DefaultWorkerID, nil
}

func parseStrictWorkerID(raw, source string) (int64, error) {
	id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", source, raw, err)
	}
	if id < MinWorkerID || id > MaxWorkerID {
		return 0, fmt.Errorf("%s=%d out of range [%d, %d]", source, id, MinWorkerID, MaxWorkerID)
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
	if workerID < MinWorkerID || workerID > MaxWorkerID {
		return 0, fmt.Errorf("POD_NAME %q parsed worker_id=%d, out of range [%d, %d]", podName, workerID, MinWorkerID, MaxWorkerID)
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
