package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"idservice/sdk"
)

const (
	// DefaultWarmupDuration 服务启动后的预热保护时长，期间一律返回 -1（用于健康检查并防同秒重启重号）。
	DefaultWarmupDuration = 5 * time.Second
	// NotReadyID 预热期间返回的占位 ID。
	NotReadyID int64 = -1
)

// ServerOption 配置 GRPCServer 选项。
type ServerOption func(*GRPCServer)

// WithWarmup 自定义启动预热时长（<=0 表示不预热，常用于测试）。
func WithWarmup(d time.Duration) ServerOption {
	return func(s *GRPCServer) {
		s.warmup = d
	}
}

// GRPCServer 实现 sdk.IDServiceServer 接口。
type GRPCServer struct {
	sdk.UnimplementedIDServiceServer
	gen     *Generator
	warmup  time.Duration
	readyAt time.Time
	nowFunc func() time.Time
}

// NewGRPCServer 创建 gRPC 服务实例，默认启动后 5 秒内返回 -1。
func NewGRPCServer(gen *Generator, opts ...ServerOption) *GRPCServer {
	s := &GRPCServer{
		gen:     gen,
		warmup:  DefaultWarmupDuration,
		nowFunc: time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.warmup > 0 {
		s.readyAt = s.nowFunc().Add(s.warmup)
	}
	return s
}

// Register 将发号服务注册到 grpc.Server。
func (s *GRPCServer) Register(gs *grpc.Server) {
	sdk.RegisterIDServiceServer(gs, s)
}

func (s *GRPCServer) isWarmingUp() bool {
	return s.warmup > 0 && s.nowFunc().Before(s.readyAt)
}

// Id 返回单个 16 位固定长度 ID；服务启动 5 秒预热期内一律返回 -1。
func (s *GRPCServer) Id(_ context.Context, _ *sdk.NextIDRequest) (*sdk.NextIDResponse, error) {
	if s.isWarmingUp() {
		return &sdk.NextIDResponse{Id: NotReadyID}, nil
	}
	id, err := s.gen.NextID()
	if err != nil {
		return nil, mapError(err)
	}
	return &sdk.NextIDResponse{Id: id}, nil
}

// Ids 批量返回 16 位固定长度 ID；服务启动 5 秒预热期内一律返回 [-1]。
func (s *GRPCServer) Ids(_ context.Context, req *sdk.BatchNextIDRequest) (*sdk.BatchNextIDResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	if s.isWarmingUp() {
		return &sdk.BatchNextIDResponse{Ids: []int64{NotReadyID}}, nil
	}
	ids, err := s.gen.NextIDs(int(req.GetCount()))
	if err != nil {
		return nil, mapError(err)
	}
	return &sdk.BatchNextIDResponse{Ids: ids}, nil
}

func mapError(err error) error {
	switch {
	case errors.Is(err, ErrInvalidCount):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrClockMovedBack), errors.Is(err, ErrTimestampOverflow):
		return status.Error(codes.Internal, err.Error())
	default:
		return status.Error(codes.Unknown, err.Error())
	}
}
