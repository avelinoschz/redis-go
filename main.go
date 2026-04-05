package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/go-redis/redis_rate/v9"
	"go.uber.org/zap"
)

// RateLimiter is the interface for rate limiting requests
type RateLimiter interface {
	Wait(ctx context.Context) error
}

// ReqPerSec defines requests per second
type ReqPerSec int

// Logger is a simple wrapper for zap.Logger
type Logger struct {
	*zap.Logger
}

// Get returns the logger from context or creates a new one
func (l *Logger) Get(ctx context.Context) *zap.Logger {
	// In a real application, you might extract logger from context
	// For simplicity, we'll just return the logger
	return l.Logger
}

// NewRedisRateLimiter creates a new Redis-based rate limiter
func NewRedisRateLimiter(target string, reqPerSec ReqPerSec, redisClient redis.UniversalClient) (*RedisRateLimiter, error) {
	if redisClient == nil {
		return nil, fmt.Errorf("redis client cannot be nil")
	}
	return &RedisRateLimiter{
		limiter:   redis_rate.NewLimiter(redisClient),
		target:    target,
		reqPerSec: reqPerSec,
	}, nil
}

// RedisRateLimiter implements rate limiting using Redis
type RedisRateLimiter struct {
	limiter   *redis_rate.Limiter
	target    string
	reqPerSec ReqPerSec
}

// Wait blocks until a request is allowed
func (r *RedisRateLimiter) Wait(ctx context.Context) error {
	if r.limiter == nil {
		return fmt.Errorf("redis: limiter not properly initialized")
	}

	logger := zap.L()
	logger.Info("waiting for redis rate limiter", zap.String("target", r.target))

	for {
		res, err := r.limiter.Allow(ctx, r.target, redis_rate.PerSecond(int(r.reqPerSec)))
		if err != nil {
			return fmt.Errorf("redis: wait error for target=%s: %v", r.target, err)
		}
		if res.Allowed == 1 {
			return nil
		}

		time.Sleep(res.RetryAfter)
	}
}

func main() {
	// Parse command line flags
	redisAddr := flag.String("redis-addr", "localhost:6379", "Redis server address")
	redisPass := flag.String("redis-pass", "", "Redis password")
	redisDB := flag.Int("redis-db", 0, "Redis database")
	rateLimitVal := flag.Float64("rate-limit", 5.0, "Rate limit (requests per second)")
	target := flag.String("target", "test-target", "Target identifier for rate limiting")
	listKeys := flag.Bool("list-keys", false, "List all keys matching the pattern")
	keyPattern := flag.String("key-pattern", "*", "Pattern for listing keys")
	testRateLimit := flag.Bool("test-rate-limit", false, "Test rate limiter")
	numRequests := flag.Int("num-requests", 20, "Number of requests to test rate limiter")
	flag.Parse()

	// Initialize logger
	logger, err := zap.NewDevelopment()
	if err != nil {
		fmt.Printf("Failed to create logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	// Create Redis client
	redisClient := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:    []string{*redisAddr},
		Password: *redisPass,
		DB:       *redisDB,
	})

	// Test Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = redisClient.Ping(ctx).Result()
	if err != nil {
		logger.Fatal("Failed to connect to Redis", zap.Error(err))
	}
	logger.Info("Successfully connected to Redis", zap.String("addr", *redisAddr))

	// List keys matching pattern if requested
	if *listKeys {
		keys, err := listRedisKeys(ctx, redisClient, *keyPattern)
		if err != nil {
			logger.Error("Failed to list keys", zap.Error(err))
		} else {
			logger.Info("Redis keys", zap.Strings("keys", keys))
		}
	}

	// Test rate limiter
	if *testRateLimit {
		// Create rate limiter
		redisRateLimiter, err := NewRedisRateLimiter(*target, ReqPerSec(*rateLimitVal), redisClient)
		if err != nil {
			logger.Fatal("Failed to create Redis rate limiter", zap.Error(err))
		}

		logger.Info("Testing rate limiter",
			zap.String("target", *target),
			zap.Float64("rateLimit", *rateLimitVal),
			zap.Int("numRequests", *numRequests),
		)

		// Set up graceful shutdown
		signalCh := make(chan os.Signal, 1)
		signal.Notify(signalCh, syscall.SIGINT, syscall.SIGTERM)

		// Create a WaitGroup to wait for all goroutines to finish
		var wg sync.WaitGroup

		// Create a context that can be canceled
		testCtx, testCancel := context.WithCancel(context.Background())
		defer testCancel()

		// Start rate-limited requests
		for i := 0; i < *numRequests; i++ {
			wg.Add(1)
			go func(reqNum int) {
				defer wg.Done()

				start := time.Now()
				err := redisRateLimiter.Wait(testCtx)
				elapsed := time.Since(start)

				if err != nil {
					logger.Error("Rate limit wait failed",
						zap.Int("request", reqNum),
						zap.Error(err),
					)
					return
				}

				logger.Info("Request allowed",
					zap.Int("request", reqNum),
					zap.Duration("waitTime", elapsed),
				)
			}(i + 1)
		}

		// Wait for either completion or interrupt
		go func() {
			<-signalCh
			logger.Info("Received interrupt, shutting down...")
			testCancel()
		}()

		// Wait for all goroutines to finish
		wg.Wait()
		logger.Info("Rate limit test completed")

		// Look for rate limiter keys
		rateKeys, err := listRedisKeys(ctx, redisClient, "rate*")
		if err != nil {
			logger.Error("Failed to list rate limiter keys", zap.Error(err))
		} else {
			logger.Info("Rate limiter keys", zap.Strings("keys", rateKeys))

			// Get TTL for each key
			for _, key := range rateKeys {
				ttl, err := redisClient.TTL(ctx, key).Result()
				if err != nil {
					logger.Error("Failed to get TTL", zap.String("key", key), zap.Error(err))
				} else {
					logger.Info("Key TTL", zap.String("key", key), zap.Duration("ttl", ttl))
				}

				// If it's a hash, show the contents
				keyType, err := redisClient.Type(ctx, key).Result()
				if err != nil {
					logger.Error("Failed to get key type", zap.String("key", key), zap.Error(err))
				} else if keyType == "hash" {
					hashValues, err := redisClient.HGetAll(ctx, key).Result()
					if err != nil {
						logger.Error("Failed to get hash values", zap.String("key", key), zap.Error(err))
					} else {
						logger.Info("Hash values", zap.String("key", key), zap.Any("values", hashValues))
					}
				} else if keyType == "string" {
					strValue, err := redisClient.Get(ctx, key).Result()
					if err != nil {
						logger.Error("Failed to get string value", zap.String("key", key), zap.Error(err))
					} else {
						logger.Info("String value", zap.String("key", key), zap.String("value", strValue))
					}
				}
			}
		}
	}

	logger.Info("Shutting down...")
}

// listRedisKeys lists all keys in Redis matching the given pattern
func listRedisKeys(ctx context.Context, client redis.UniversalClient, pattern string) ([]string, error) {
	var cursor uint64
	var keys []string

	for {
		var batch []string
		var err error

		batch, cursor, err = client.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return nil, fmt.Errorf("failed to scan Redis: %w", err)
		}

		keys = append(keys, batch...)

		if cursor == 0 {
			break
		}
	}

	return keys, nil
}
