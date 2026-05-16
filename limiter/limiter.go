package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limiter struct {
	redisClient *redis.Client
}

func NewLimiter(redisClient *redis.Client) *Limiter {
	return &Limiter{
		redisClient: redisClient,
	}
}

func (l *Limiter) Allow(ctx context.Context, limit int, window time.Duration, key string) (bool, error) {
	currentTime := time.Now().UnixNano()
	windowNanos := int64(window)
	keyLogs := fmt.Sprintf("%s_logs", key)

	pipe := l.redisClient.TxPipeline()

	pipe.ZRemRangeByScore(ctx, keyLogs, "0", fmt.Sprintf("%d", currentTime-windowNanos))

	pipe.ZAdd(ctx, keyLogs, redis.Z{
		Score:  float64(currentTime),
		Member: currentTime,
	})

	pipe.Expire(ctx, keyLogs, window+time.Second)

	pipe.ZCard(ctx, keyLogs)

	cmds, err := pipe.Exec(ctx)
	if err != nil {
		return false, err
	}

	count := cmds[3].(*redis.IntCmd).Val()

	if count > int64(limit) {
		l.redisClient.ZRem(ctx, keyLogs, currentTime)
		return false, nil
	}

	return true, nil
}
