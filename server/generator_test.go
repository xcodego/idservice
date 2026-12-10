package server

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewGeneratorValidation(t *testing.T) {
	for _, invalid := range []int64{0, 5, 100, -1} {
		if _, err := NewGenerator(invalid); !errors.Is(err, ErrInvalidWorkerID) {
			t.Fatalf("expected ErrInvalidWorkerID for workerID=%d, got %v", invalid, err)
		}
	}
	for id := MinWorkerID; id <= MaxWorkerID; id++ {
		if _, err := NewGenerator(id); err != nil {
			t.Fatalf("unexpected error for workerID=%d: %v", id, err)
		}
	}
}

func TestNextIDLengthUniqueAndParse(t *testing.T) {
	g, err := NewGenerator(2)
	if err != nil {
		t.Fatal(err)
	}

	const n = 50000
	seen := make(map[int64]struct{}, n)
	var prev int64
	for i := 0; i < n; i++ {
		id, err := g.NextID()
		if err != nil {
			t.Fatalf("NextID failed at %d: %v", i, err)
		}
		if id < BaseOffset || id > MaxID {
			t.Fatalf("id %d is not strictly 16 digits", id)
		}
		if _, exists := seen[id]; exists {
			t.Fatalf("duplicate id: %d", id)
		}
		seen[id] = struct{}{}
		if id <= prev {
			t.Fatalf("id not strictly increasing: prev=%d curr=%d", prev, id)
		}
		prev = id

		parsed, err := Parse(id)
		if err != nil {
			t.Fatalf("Parse(%d) failed: %v", id, err)
		}
		if parsed.WorkerID != 2 {
			t.Fatalf("expected workerID=2, got %d", parsed.WorkerID)
		}
	}
}

func TestNextIDsBatchAndValidation(t *testing.T) {
	g, err := NewGenerator(1)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := g.NextIDs(0); !errors.Is(err, ErrInvalidCount) {
		t.Fatalf("expected ErrInvalidCount for 0, got %v", err)
	}
	if _, err := g.NextIDs(MaxBatchSize + 1); !errors.Is(err, ErrInvalidCount) {
		t.Fatalf("expected ErrInvalidCount for MaxBatchSize+1, got %v", err)
	}

	ids, err := g.NextIDs(1000)
	if err != nil {
		t.Fatalf("NextIDs failed: %v", err)
	}
	if len(ids) != 1000 {
		t.Fatalf("expected 1000 ids, got %d", len(ids))
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("ids not increasing at %d: %d <= %d", i, ids[i], ids[i-1])
		}
	}
}

func TestConcurrentAcrossWorkers(t *testing.T) {
	const perWorker = 20000
	var all sync.Map
	var wg sync.WaitGroup

	for w := MinWorkerID; w <= MaxWorkerID; w++ {
		g, err := NewGenerator(w)
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func(gen *Generator, wid int64) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id, err := gen.NextID()
				if err != nil {
					t.Errorf("NextID error: %v", err)
					return
				}
				if id < BaseOffset || id > MaxID {
					t.Errorf("id out of 16-digit range: %d", id)
					return
				}
				parsed, err := Parse(id)
				if err != nil || parsed.WorkerID != wid {
					t.Errorf("worker mismatch: want %d, got %+v (err=%v)", wid, parsed, err)
					return
				}
				if _, loaded := all.LoadOrStore(id, struct{}{}); loaded {
					t.Errorf("duplicate id across workers: %d", id)
					return
				}
			}
		}(g, w)
	}
	wg.Wait()
}

func TestBoundaryAnd50YearCapacity(t *testing.T) {
	// 50 年 = 50 * 365.25 * 86400 = 1,577,880,000 秒，应小于 MaxSeconds
	const fiftyYearsSec int64 = 50 * 365.25 * 86400
	if MaxSeconds <= fiftyYearsSec {
		t.Fatalf("MaxSeconds=%d does not cover 50 years (%d)", MaxSeconds, fiftyYearsSec)
	}

	minID := encodeID(0, 0, 0)
	maxID := encodeID(MaxSeconds-1, WorkerCount-1, MaxSeqPerSec-1)
	if minID != BaseOffset {
		t.Fatalf("expected minID=%d, got %d", BaseOffset, minID)
	}
	if maxID > MaxID {
		t.Fatalf("maxID=%d exceeds 16-digit MaxID=%d", maxID, MaxID)
	}
	// JS 安全整数校验：maxID 必须 <= 2^53-1 且能被 float64 精确往返
	if maxID > 9_007_199_254_740_991 || int64(float64(maxID)) != maxID {
		t.Fatalf("maxID=%d is not a JS-safe integer", maxID)
	}

	parsed, err := Parse(maxID)
	if err != nil {
		t.Fatalf("Parse(maxID) failed: %v", err)
	}
	if parsed.RelSec != MaxSeconds-1 || parsed.WorkerID != MaxWorkerID || parsed.Sequence != MaxSeqPerSec-1 {
		t.Fatalf("unexpected parsed maxID: %+v", parsed)
	}

	if _, err := Parse(BaseOffset - 1); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("expected ErrInvalidID for BaseOffset-1, got %v", err)
	}
	if _, err := Parse(maxID + 1); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("expected ErrInvalidID for maxID+1, got %v", err)
	}
}

func TestClockBackwardAndOverflow(t *testing.T) {
	g, err := NewGenerator(1)
	if err != nil {
		t.Fatal(err)
	}

	var mockSec atomic.Int64
	mockSec.Store(DefaultEpoch.Unix() + 100)
	g.nowFunc = func() time.Time {
		return time.Unix(mockSec.Load(), 0).UTC()
	}

	if _, err := g.NextID(); err != nil {
		t.Fatal(err)
	}

	// 大幅回拨（超过 MaxClockBackwardSec）应返回错误
	mockSec.Store(DefaultEpoch.Unix() + 90)
	if _, err := g.NextID(); !errors.Is(err, ErrClockMovedBack) {
		t.Fatalf("expected ErrClockMovedBack, got %v", err)
	}

	// 超出最大时间跨度应返回错误
	mockSec.Store(DefaultEpoch.Unix() + MaxSeconds)
	if _, err := g.NextID(); !errors.Is(err, ErrTimestampOverflow) {
		t.Fatalf("expected ErrTimestampOverflow, got %v", err)
	}
}

func BenchmarkNextID(b *testing.B) {
	g, err := NewGenerator(1)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := g.NextID(); err != nil {
			b.Fatal(err)
		}
	}
}
