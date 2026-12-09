package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestAdminLoginEmailChallenge(t *testing.T) {
	ctx := context.Background()
	server := miniredis.RunT(t)
	redisA := redis.NewClient(&redis.Options{Addr: server.Addr()})
	redisB := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = redisA.Close(); _ = redisB.Close() })
	first, second := NewAdminLoginEmailCache(redisA), NewAdminLoginEmailCache(redisB)
	const userID = int64(1)
	const ttl = 5 * time.Minute

	reserved, err := first.ReserveSend(ctx, userID, time.Minute)
	require.NoError(t, err)
	require.True(t, reserved)
	reserved, err = second.ReserveSend(ctx, userID, time.Minute)
	require.NoError(t, err)
	require.False(t, reserved)

	require.NoError(t, first.CreateChallenge(ctx, "first", "abc", ttl))
	verified, err := second.VerifyChallenge(ctx, "first", "def", userID, "ip-b", 5)
	require.NoError(t, err)
	require.False(t, verified)
	trusted, err := first.Trusted(ctx, userID, "ip-b")
	require.NoError(t, err)
	require.False(t, trusted)

	var wg sync.WaitGroup
	accepted := make(chan bool, 2)
	failures := make(chan error, 2)
	for _, cache := range []*redis.Client{redisA, redisB} {
		wg.Go(func() {
			ok, verifyErr := NewAdminLoginEmailCache(cache).VerifyChallenge(ctx, "first", "abc", userID, "ip-a", 5)
			accepted <- ok
			failures <- verifyErr
		})
	}
	wg.Wait()
	require.NoError(t, <-failures)
	require.NoError(t, <-failures)
	require.NotEqual(t, <-accepted, <-accepted)
	trusted, err = second.Trusted(ctx, userID, "ip-a")
	require.NoError(t, err)
	require.True(t, trusted)

	require.NoError(t, first.CreateChallenge(ctx, "second", "def", ttl))
	verified, err = second.VerifyChallenge(ctx, "second", "def", userID, "ip-b", 5)
	require.NoError(t, err)
	require.True(t, verified)
	trusted, err = first.Trusted(ctx, userID, "ip-a")
	require.NoError(t, err)
	require.False(t, trusted)

	require.NoError(t, first.CreateChallenge(ctx, "limited", "abc", ttl))
	for range 5 {
		verified, err = second.VerifyChallenge(ctx, "limited", "def", userID, "ip-a", 5)
		require.NoError(t, err)
		require.False(t, verified)
	}
	verified, err = second.VerifyChallenge(ctx, "limited", "abc", userID, "ip-a", 5)
	require.NoError(t, err)
	require.False(t, verified)

	require.NoError(t, first.CreateChallenge(ctx, "expired", "abc", ttl))
	server.FastForward(ttl - time.Second)
	verified, err = second.VerifyChallenge(ctx, "expired", "def", userID, "ip-a", 5)
	require.NoError(t, err)
	require.False(t, verified)
	server.FastForward(2 * time.Second)
	verified, err = second.VerifyChallenge(ctx, "expired", "abc", userID, "ip-a", 5)
	require.NoError(t, err)
	require.False(t, verified)
}
