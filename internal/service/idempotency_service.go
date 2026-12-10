package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type RedisIdempotencyService struct {
	client *redis.Client
}

func NewRedisIdempotencyService(client *redis.Client) *RedisIdempotencyService {
	return &RedisIdempotencyService{client: client}
}

// Acquire attempts to claim an idempotency key for execution.
// Returns (nil, nil) when the caller has acquired the lock and should execute the handler.
// Returns (*CachedHTTPResponse, nil) when a completed response is ready to be replayed.
// Returns ErrIdempotencyConflict if the payload hash differs, or ErrIdempotencyInFlight if still executing.
func (s *RedisIdempotencyService) Acquire(
	ctx context.Context,
	key, requestHash string,
	lockTTL time.Duration,
) (*domain.CachedHTTPResponse, error) {
	placeholder := domain.CachedHTTPResponse{
		RequestHash: requestHash,
		InFlight:    true,
	}
	raw, err := json.Marshal(placeholder)
	if err != nil {
		return nil, fmt.Errorf("marshal idempotency lock: %w", err)
	}

	acquired, err := s.client.SetNX(ctx, key, raw, lockTTL).Result()
	if err != nil {
		return nil, fmt.Errorf("redis setnx idempotency: %w", err)
	}
	if acquired {
		return nil, nil
	}

	existingRaw, err := s.client.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			// Key expired right between SetNX and Get; retry once.
			acquiredRetry, retryErr := s.client.SetNX(ctx, key, raw, lockTTL).Result()
			if retryErr != nil {
				return nil, fmt.Errorf("redis retry setnx idempotency: %w", retryErr)
			}
			if acquiredRetry {
				return nil, nil
			}
			return nil, domain.ErrIdempotencyInFlight
		}
		return nil, fmt.Errorf("redis get idempotency: %w", err)
	}

	var existing domain.CachedHTTPResponse
	if err := json.Unmarshal([]byte(existingRaw), &existing); err != nil {
		return nil, fmt.Errorf("unmarshal cached idempotency response: %w", err)
	}

	if existing.RequestHash != requestHash {
		return nil, domain.ErrIdempotencyConflict
	}
	if existing.InFlight {
		return nil, domain.ErrIdempotencyInFlight
	}

	return &existing, nil
}

func (s *RedisIdempotencyService) SaveResponse(
	ctx context.Context,
	key string,
	resp domain.CachedHTTPResponse,
	ttl time.Duration,
) error {
	resp.InFlight = false
	raw, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("marshal cached response: %w", err)
	}
	if err := s.client.Set(ctx, key, raw, ttl).Err(); err != nil {
		return fmt.Errorf("redis save idempotency response: %w", err)
	}
	return nil
}

func (s *RedisIdempotencyService) Release(ctx context.Context, key string) error {
	return s.client.Del(ctx, key).Err()
}
