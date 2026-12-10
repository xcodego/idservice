package sdk_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"idservice/sdk"
	"idservice/server"
)

type testNode struct {
	addr string
	gs   *grpc.Server
	lis  net.Listener
}

func startCluster(t *testing.T, count int, warmup time.Duration) []*testNode {
	t.Helper()
	nodes := make([]*testNode, 0, count)
	for i := 0; i < count; i++ {
		gen, err := server.NewGenerator(int64(i + 1))
		if err != nil {
			t.Fatalf("NewGenerator(%d): %v", i+1, err)
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		server.NewGRPCServer(gen, server.WithWarmup(warmup)).Register(gs)
		go func() {
			_ = gs.Serve(lis)
		}()
		nodes = append(nodes, &testNode{
			addr: lis.Addr().String(),
			gs:   gs,
			lis:  lis,
		})
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.gs.Stop()
		}
	})
	return nodes
}

func TestClientRoundRobinAndBatch(t *testing.T) {
	nodes := startCluster(t, 4, 0)
	addrs := make([]string, len(nodes))
	for i, n := range nodes {
		addrs[i] = n.addr
	}

	cli, err := sdk.NewClient(addrs, sdk.WithoutLocalCache())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()
	workerHits := make(map[int64]int)
	for i := 0; i < 40; i++ {
		id, err := cli.Id(ctx)
		if err != nil {
			t.Fatalf("Id(%d): %v", i, err)
		}
		parsed, err := server.Parse(id)
		if err != nil {
			t.Fatalf("Parse(%d): %v", id, err)
		}
		workerHits[parsed.WorkerID]++
	}

	if len(workerHits) < 2 {
		t.Fatalf("expected round_robin across multiple workers, got hits=%v", workerHits)
	}

	ids, err := cli.Ids(ctx, 200)
	if err != nil {
		t.Fatalf("Ids: %v", err)
	}
	if len(ids) != 200 {
		t.Fatalf("expected 200 ids, got %d", len(ids))
	}
}

func TestClientFailoverRetry(t *testing.T) {
	nodes := startCluster(t, 4, 0)
	addrs := make([]string, len(nodes))
	for i, n := range nodes {
		addrs[i] = n.addr
	}

	cli, err := sdk.NewClient(addrs, sdk.WithoutLocalCache(), sdk.WithMaxRetries(4))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()
	if _, err := cli.Id(ctx); err != nil {
		t.Fatalf("warmup Id: %v", err)
	}

	nodes[0].gs.Stop()
	nodes[1].gs.Stop()
	time.Sleep(50 * time.Millisecond)

	for i := 0; i < 20; i++ {
		id, err := cli.Id(ctx)
		if err != nil {
			t.Fatalf("Id after failover (%d): %v", i, err)
		}
		if id < server.BaseOffset || id > server.MaxID {
			t.Fatalf("invalid 16-digit id: %d", id)
		}
	}
}

func TestClientWarmupReturnsMinusOneAndRetriesOtherNode(t *testing.T) {
	// 2 台在 5 秒预热期（返回 -1），2 台已就绪
	warming := startCluster(t, 2, 5*time.Second)
	ready := startCluster(t, 2, 0)

	addrs := []string{warming[0].addr, warming[1].addr, ready[0].addr, ready[1].addr}
	cli, err := sdk.NewClient(addrs, sdk.WithoutLocalCache(), sdk.WithMaxRetries(4))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()
	for i := 0; i < 20; i++ {
		id, err := cli.Id(ctx)
		if err != nil {
			t.Fatalf("Id(%d) expected retry to ready node, got err: %v", i, err)
		}
		if id == server.NotReadyID || id < server.BaseOffset || id > server.MaxID {
			t.Fatalf("unexpected id: %d", id)
		}
	}

	ids, err := cli.Ids(ctx, 50)
	if err != nil {
		t.Fatalf("Ids expected retry to ready node, got err: %v", err)
	}
	if len(ids) != 50 {
		t.Fatalf("expected 50 ids, got %d", len(ids))
	}
}

func TestClientAllNodesWarmingUpReturnsError(t *testing.T) {
	nodes := startCluster(t, 2, 5*time.Second)
	addrs := []string{nodes[0].addr, nodes[1].addr}

	cli, err := sdk.NewClient(addrs, sdk.WithLocalCache(10, 3), sdk.WithMaxRetries(2))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()
	if _, err := cli.Id(ctx); !errors.Is(err, sdk.ErrServerWarmingUp) {
		t.Fatalf("expected ErrServerWarmingUp for Id, got %v", err)
	}
	if _, err := cli.Ids(ctx, 10); !errors.Is(err, sdk.ErrServerWarmingUp) {
		t.Fatalf("expected ErrServerWarmingUp for Ids, got %v", err)
	}
}

func TestClientLocalCacheConcurrent(t *testing.T) {
	nodes := startCluster(t, 4, 0)
	addrs := make([]string, len(nodes))
	for i, n := range nodes {
		addrs[i] = n.addr
	}

	cli, err := sdk.NewClient(addrs, sdk.WithLocalCache(200, 60))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	const goroutines = 8
	const perG = 500
	var seen sync.Map
	var wg sync.WaitGroup

	ctx := context.Background()
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				id, err := cli.Id(ctx)
				if err != nil {
					t.Errorf("Id: %v", err)
					return
				}
				if id < server.BaseOffset || id > server.MaxID {
					t.Errorf("id out of 16-digit range: %d", id)
					return
				}
				if _, dup := seen.LoadOrStore(id, struct{}{}); dup {
					t.Errorf("duplicate id from local cache: %d", id)
					return
				}
			}
		}()
	}
	wg.Wait()
}
