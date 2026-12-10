package server

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

const (
	// BaseOffset 基准偏移量 10^15，保证生成的 ID 严格为 16 位十进制数字（首位 1~9）。
	BaseOffset int64 = 1_000_000_000_000_000
	// MaxID 上限为 JavaScript 安全整数 2^53 - 1，保证所有 ID 可被 JS Number 精确表示。
	MaxID int64 = 9_007_199_254_740_991

	// WorkerCount 支持的机器总数（4 台）。
	WorkerCount int64 = 4
	// MinWorkerID 对外 worker_id 的最小值（从 1 开始）。
	MinWorkerID int64 = 1
	// MaxWorkerID 对外 worker_id 的最大值（4）。
	MaxWorkerID int64 = MinWorkerID + WorkerCount - 1

	// MaxSeqPerSec 单机每秒最大序列容量（126.8 万/秒/台，4 台合计约 507.2 万/秒）。
	MaxSeqPerSec int64 = 1_268_000

	// MaxSeconds 最大可用相对秒数：floor((2^53-1 - 10^15 + 1) / (4 * 1_268_000)) = 1,578,706,477 秒（约 50.03 年）。
	MaxSeconds int64 = (MaxID - BaseOffset + 1) / (WorkerCount * MaxSeqPerSec)

	// MaxClockBackwardSec 允许自动等待恢复的最大时钟回拨秒数。
	MaxClockBackwardSec int64 = 5

	// MaxBatchSize 单次批量发号上限。
	MaxBatchSize = 10000
)

// DefaultEpoch 固定纪元：2026-12-01 00:00:00 UTC（写死在代码中，防止误改导致重号）。
var DefaultEpoch = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

var (
	ErrInvalidWorkerID   = errors.New("worker_id must be in range [1, 4]")
	ErrInvalidCount      = fmt.Errorf("count must be in range [1, %d]", MaxBatchSize)
	ErrClockMovedBack    = errors.New("clock moved backwards beyond tolerance")
	ErrTimestampOverflow = errors.New("timestamp exceeded capacity (about 50 years)")
	ErrInvalidID         = errors.New("id is out of valid 16-digit range")
)

// ParsedID 反解后的 ID 结构。
type ParsedID struct {
	Timestamp time.Time
	RelSec    int64
	WorkerID  int64 // 对外 worker_id，范围 1 ~ 4
	Sequence  int64
}

// Generator 16 位固定长度满空间发号器（线程安全）。
type Generator struct {
	mu       sync.Mutex
	workerID int64 // 对外 worker_id，范围 1 ~ 4
	epochSec int64
	lastSec  int64
	seq      int64

	// nowFunc 可在测试中注入自定义时钟。
	nowFunc func() time.Time
}

// NewGenerator 创建发号器，workerID 必须在 [1, 4] 范围内。
func NewGenerator(workerID int64) (*Generator, error) {
	if workerID < MinWorkerID || workerID > MaxWorkerID {
		return nil, ErrInvalidWorkerID
	}
	return &Generator{
		workerID: workerID,
		epochSec: DefaultEpoch.Unix(),
		lastSec:  -1,
		nowFunc:  time.Now,
	}, nil
}

// NextID 生成单个 16 位固定长度 ID。
func (g *Generator) NextID() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.nextLocked()
}

// NextIDs 批量生成 count 个 16 位固定长度 ID（count 范围 1 ~ MaxBatchSize）。
func (g *Generator) NextIDs(count int) ([]int64, error) {
	if count < 1 || count > MaxBatchSize {
		return nil, ErrInvalidCount
	}

	ids := make([]int64, count)
	g.mu.Lock()
	defer g.mu.Unlock()

	for i := 0; i < count; i++ {
		id, err := g.nextLocked()
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}

func (g *Generator) nextLocked() (int64, error) {
	nowSec := g.currentRelSec()

	if nowSec < g.lastSec {
		diff := g.lastSec - nowSec
		if diff > MaxClockBackwardSec {
			Logger.Error("clock moved backwards beyond tolerance",
				zap.Int64("worker_id", g.workerID),
				zap.Int64("last_sec", g.lastSec),
				zap.Int64("now_sec", nowSec),
				zap.Int64("diff_sec", diff),
				zap.Int64("max_tolerance_sec", MaxClockBackwardSec),
			)
			return 0, fmt.Errorf("%w: moved back %d seconds", ErrClockMovedBack, diff)
		}
		Logger.Warn("clock moved backwards, waiting for recovery",
			zap.Int64("worker_id", g.workerID),
			zap.Int64("last_sec", g.lastSec),
			zap.Int64("now_sec", nowSec),
			zap.Int64("diff_sec", diff),
		)
		nowSec = g.waitUntilSec(g.lastSec)
	}

	if nowSec >= MaxSeconds {
		Logger.Error("timestamp exceeded capacity",
			zap.Int64("worker_id", g.workerID),
			zap.Int64("now_sec", nowSec),
			zap.Int64("max_seconds", MaxSeconds),
		)
		return 0, ErrTimestampOverflow
	}

	if nowSec == g.lastSec {
		g.seq++
		if g.seq >= MaxSeqPerSec {
			Logger.Warn("sequence exhausted for current second, waiting for next second",
				zap.Int64("worker_id", g.workerID),
				zap.Int64("sec", g.lastSec),
				zap.Int64("max_seq_per_sec", MaxSeqPerSec),
			)
			nowSec = g.waitUntilSec(g.lastSec + 1)
			if nowSec >= MaxSeconds {
				Logger.Error("timestamp exceeded capacity after sequence rollover",
					zap.Int64("worker_id", g.workerID),
					zap.Int64("now_sec", nowSec),
					zap.Int64("max_seconds", MaxSeconds),
				)
				return 0, ErrTimestampOverflow
			}
			g.lastSec = nowSec
			g.seq = 0
		}
	} else {
		g.lastSec = nowSec
		g.seq = 0
	}

	return encodeID(g.lastSec, g.workerID-MinWorkerID, g.seq), nil
}

func (g *Generator) currentRelSec() int64 {
	return g.nowFunc().Unix() - g.epochSec
}

func (g *Generator) waitUntilSec(targetSec int64) int64 {
	for {
		now := g.nowFunc()
		rel := now.Unix() - g.epochSec
		if rel >= targetSec {
			return rel
		}
		sleepDur := time.Duration(targetSec-rel)*time.Second - time.Duration(now.Nanosecond())
		if sleepDur <= 0 {
			sleepDur = time.Millisecond
		} else if sleepDur > 10*time.Millisecond {
			sleepDur = 10 * time.Millisecond
		}
		time.Sleep(sleepDur)
	}
}

// encodeID 编码 ID。workerSlot 为内部槽位 0 ~ 3（对应 worker_id 1 ~ 4）。
func encodeID(relSec, workerSlot, seq int64) int64 {
	return BaseOffset + (relSec*WorkerCount+workerSlot)*MaxSeqPerSec + seq
}

// Parse 反解 16 位 ID，还原生成时间、worker_id（1 ~ 4）与序列号。
func Parse(id int64) (ParsedID, error) {
	maxValidID := encodeID(MaxSeconds-1, WorkerCount-1, MaxSeqPerSec-1)
	if id < BaseOffset || id > maxValidID {
		return ParsedID{}, ErrInvalidID
	}

	offset := id - BaseOffset
	seq := offset % MaxSeqPerSec
	q := offset / MaxSeqPerSec
	workerSlot := q % WorkerCount
	relSec := q / WorkerCount

	return ParsedID{
		Timestamp: time.Unix(DefaultEpoch.Unix()+relSec, 0).UTC(),
		RelSec:    relSec,
		WorkerID:  workerSlot + MinWorkerID,
		Sequence:  seq,
	}, nil
}
