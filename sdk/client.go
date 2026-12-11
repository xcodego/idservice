package sdk

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

const (
	defaultRPCTimeout    = time.Second
	defaultMaxRetries    = 4
	defaultCacheLowWater = 500000
	defaultRefillRate    = 50000 // 默认后台补货速率：5 万个/秒
	maxRPCBatchSize      = 10000
	notReadyID           = int64(-1)
)

var (
	ErrNoAddresses     = errors.New("at least one server address is required")
	ErrClientClosed    = errors.New("idservice client is closed")
	ErrServerWarmingUp = errors.New("idservice node is warming up (returned -1)")
)

var resolverSeq atomic.Uint64

type clientConfig struct {
	rpcTimeout    time.Duration
	maxRetries    int
	enableCache   bool
	cacheLowWater int
	refillRate    int
	dialOptions   []grpc.DialOption
}

// Option 配置 Client 行为。
type Option func(*clientConfig)

// WithRPCTimeout 设置单次 RPC 默认超时时间。
func WithRPCTimeout(d time.Duration) Option {
	return func(c *clientConfig) {
		if d > 0 {
			c.rpcTimeout = d
		}
	}
}

// WithMaxRetries 设置故障重试最大尝试次数（默认 4 次，含首次调用）。
func WithMaxRetries(n int) Option {
	return func(c *clientConfig) {
		if n >= 1 {
			c.maxRetries = n
		}
	}
}

// WithLocalCache 启用本地批量预取缓存，Id 优先从本地内存获取并在余量低于 lowWater 时异步补货。
func WithLocalCache(lowWater int) Option {
	return func(c *clientConfig) {
		c.enableCache = true
		if lowWater > 0 {
			c.cacheLowWater = lowWater
		}
	}
}

// WithoutLocalCache 关闭本地缓存，每次 Id 直接走 gRPC。
func WithoutLocalCache() Option {
	return func(c *clientConfig) {
		c.enableCache = false
	}
}

// WithRefillRate 设置后台补货速率上限（单位：个/秒，默认 50000）。
func WithRefillRate(idsPerSec int) Option {
	return func(c *clientConfig) {
		if idsPerSec > 0 {
			c.refillRate = idsPerSec
		}
	}
}

// WithDialOptions 追加自定义 gRPC DialOption（如 TLS 凭证）。
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *clientConfig) {
		c.dialOptions = append(c.dialOptions, opts...)
	}
}

// Client 发号服务 Go SDK 客户端，内置多地址 round_robin 负载均衡、故障重试与本地缓存。
type Client struct {
	conn   *grpc.ClientConn
	rpc    IDServiceClient
	cfg    clientConfig
	closed atomic.Bool

	cacheCh  chan int64
	refillCh chan struct{}
	cancelBg context.CancelFunc
	bgWg     sync.WaitGroup
	refillMu sync.Mutex
	rBuilder *manual.Resolver
}

// NewClient 创建支持多地址 round_robin 负载均衡、故障重试与本地缓存的发号客户端。
func NewClient(addrs []string, opts ...Option) (*Client, error) {
	if len(addrs) == 0 {
		return nil, ErrNoAddresses
	}

	cfg := clientConfig{
		rpcTimeout:    defaultRPCTimeout,
		maxRetries:    defaultMaxRetries,
		enableCache:   true,
		cacheLowWater: defaultCacheLowWater,
		refillRate:    defaultRefillRate,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	scheme := fmt.Sprintf("idservice-static-%d", resolverSeq.Add(1))
	rb := manual.NewBuilderWithScheme(scheme)
	endpoints := make([]resolver.Endpoint, 0, len(addrs))
	for _, a := range addrs {
		endpoints = append(endpoints, resolver.Endpoint{
			Addresses: []resolver.Address{{Addr: a}},
		})
	}
	rb.InitialState(resolver.State{Endpoints: endpoints})

	serviceConfig := fmt.Sprintf(`{
		"loadBalancingConfig": [{"round_robin": {}}],
		"methodConfig": [{
			"name": [{"service": "idservice.v1.IDService"}],
			"retryPolicy": {
				"maxAttempts": %d,
				"initialBackoff": "0.05s",
				"maxBackoff": "0.2s",
				"backoffMultiplier": 2,
				"retryableStatusCodes": ["UNAVAILABLE", "DEADLINE_EXCEEDED"]
			}
		}]
	}`, cfg.maxRetries)

	dialOpts := []grpc.DialOption{
		grpc.WithResolvers(rb),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	}
	dialOpts = append(dialOpts, cfg.dialOptions...)

	conn, err := grpc.NewClient(scheme+":///idservice", dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("create grpc client: %w", err)
	}

	c := &Client{
		conn:     conn,
		rpc:      NewIDServiceClient(conn),
		cfg:      cfg,
		rBuilder: rb,
	}

	if cfg.enableCache {
		bgCtx, cancel := context.WithCancel(context.Background())
		c.cancelBg = cancel
		c.cacheCh = make(chan int64, cfg.cacheLowWater+maxRPCBatchSize)
		c.refillCh = make(chan struct{}, 1)
		c.bgWg.Add(1)
		go c.refillLoop(bgCtx)
		c.triggerRefill()
	}

	return c, nil
}

// Id 获取单个 16 位固定长度 ID。
// 启用本地缓存时优先从内存获取，余量不足时异步批量补货；缓存为空时同步拉取。
func (c *Client) Id(ctx context.Context) (int64, error) {
	if c.closed.Load() {
		return 0, ErrClientClosed
	}

	if !c.cfg.enableCache {
		return c.idRPC(ctx)
	}

	// 快速路径：直接从本地缓存取
	select {
	case id := <-c.cacheCh:
		if len(c.cacheCh) < c.cfg.cacheLowWater {
			c.triggerRefill()
		}
		return id, nil
	default:
	}

	// 缓存为空：同步拉取一批并回填，剩余部分交给后台限速补货
	if _, err := c.refillBatch(ctx); err != nil {
		// 批量拉取失败时降级为单次 RPC
		return c.idRPC(ctx)
	}
	if len(c.cacheCh) < c.cfg.cacheLowWater {
		c.triggerRefill()
	}

	select {
	case id := <-c.cacheCh:
		return id, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Ids 批量获取 count 个 16 位固定长度 ID（走 gRPC round_robin + 故障重试）。
// 若命中预热中的节点（返回 -1），会自动换节点重试，全部失败则返回 ErrServerWarmingUp。
func (c *Client) Ids(ctx context.Context, count int32) ([]int64, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}

	var lastErr error
	for attempt := 0; attempt < c.cfg.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		callCtx, cancel := c.withDefaultTimeout(ctx)
		resp, err := c.rpc.Ids(callCtx, &BatchNextIDRequest{Count: count})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}

		ids := resp.GetIds()
		if hasNotReadyID(ids) {
			lastErr = ErrServerWarmingUp
			continue
		}
		return ids, nil
	}
	return nil, lastErr
}

// Close 关闭客户端并释放连接和后台协程。
func (c *Client) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.cancelBg != nil {
		c.cancelBg()
		c.bgWg.Wait()
	}
	return c.conn.Close()
}

func (c *Client) idRPC(ctx context.Context) (int64, error) {
	var lastErr error
	for attempt := 0; attempt < c.cfg.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}

		callCtx, cancel := c.withDefaultTimeout(ctx)
		resp, err := c.rpc.Id(callCtx, &NextIDRequest{})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}

		if resp.GetId() == notReadyID {
			lastErr = ErrServerWarmingUp
			continue
		}
		return resp.GetId(), nil
	}
	return 0, lastErr
}

func hasNotReadyID(ids []int64) bool {
	if len(ids) == 0 {
		return true
	}
	for _, id := range ids {
		if id == notReadyID {
			return true
		}
	}
	return false
}

func (c *Client) withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.cfg.rpcTimeout)
}

func (c *Client) triggerRefill() {
	select {
	case c.refillCh <- struct{}{}:
	default:
	}
}

func (c *Client) refillLoop(ctx context.Context) {
	defer c.bgWg.Done()

	var nextAllowed time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.refillCh:
			for len(c.cacheCh) < c.cfg.cacheLowWater {
				if wait := time.Until(nextAllowed); wait > 0 {
					timer := time.NewTimer(wait)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}

				if len(c.cacheCh) >= c.cfg.cacheLowWater {
					break
				}

				start := time.Now()
				n, err := c.refillBatch(ctx)
				if err != nil {
					break
				}
				if n > 0 && c.cfg.refillRate > 0 {
					interval := time.Duration(int64(n) * int64(time.Second) / int64(c.cfg.refillRate))
					nextAllowed = start.Add(interval)
				}
			}
		}
	}
}

func (c *Client) refillBatch(ctx context.Context) (int, error) {
	c.refillMu.Lock()
	defer c.refillMu.Unlock()

	if len(c.cacheCh) >= c.cfg.cacheLowWater {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		if len(c.cacheCh) > 0 {
			return 0, nil
		}
		return 0, err
	}

	ids, err := c.Ids(ctx, maxRPCBatchSize)
	if err != nil {
		if len(c.cacheCh) > 0 {
			return 0, nil
		}
		return 0, err
	}
	for _, id := range ids {
		select {
		case c.cacheCh <- id:
		default:
			// 缓冲已满，直接返回
			return len(ids), nil
		}
	}
	return len(ids), nil
}
