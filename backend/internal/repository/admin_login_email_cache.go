package repository

import (
	"context"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const adminLoginEmailPrefix = "auth:admin-login-email:"

type adminLoginEmailCache struct {
	rdb *redis.Client
}

func NewAdminLoginEmailCache(rdb *redis.Client) service.AdminLoginEmailCache {
	return &adminLoginEmailCache{rdb: rdb}
}

func (c *adminLoginEmailCache) Trusted(ctx context.Context, userID int64, fingerprint string) (bool, error) {
	value, err := c.rdb.Get(ctx, adminLoginEmailPrefix+"ip:"+strconv.FormatInt(userID, 10)).Result()
	if err == redis.Nil {
		return false, nil
	}
	return value == fingerprint, err
}

func (c *adminLoginEmailCache) ReserveSend(ctx context.Context, userID int64, ttl time.Duration) (bool, error) {
	return c.rdb.SetNX(ctx, adminLoginEmailPrefix+"send:"+strconv.FormatInt(userID, 10), "1", ttl).Result()
}

func (c *adminLoginEmailCache) CreateChallenge(ctx context.Context, token, digest string, ttl time.Duration) error {
	return c.rdb.Set(ctx, adminLoginEmailPrefix+"challenge:"+token, digest, ttl).Err()
}

func (c *adminLoginEmailCache) DeleteChallenge(ctx context.Context, token string) error {
	return c.rdb.Del(ctx, adminLoginEmailPrefix+"challenge:"+token).Err()
}

// Only a successful verification sets the last trusted IP. It consumes the
// challenge in the same operation so concurrent submissions cannot both pass.
var verifyAdminLoginEmail = redis.NewScript(`
local value = redis.call('GET', KEYS[1])
if not value then return 0 end
local digest, failures = string.match(value, '^([0-9a-f]+):?(%d*)$')
if not digest then return 0 end
if digest == ARGV[1] then
	redis.call('SET', KEYS[2], ARGV[2])
	redis.call('DEL', KEYS[1])
	return 1
end
failures = (tonumber(failures) or 0) + 1
if failures >= tonumber(ARGV[3]) then
	redis.call('DEL', KEYS[1])
else
	redis.call('SET', KEYS[1], digest .. ':' .. failures, 'KEEPTTL')
end
return 0
`)

func (c *adminLoginEmailCache) VerifyChallenge(ctx context.Context, token, digest string, userID int64, fingerprint string, attempts int) (bool, error) {
	keys := []string{
		adminLoginEmailPrefix + "challenge:" + token,
		adminLoginEmailPrefix + "ip:" + strconv.FormatInt(userID, 10),
	}
	result, err := verifyAdminLoginEmail.Run(ctx, c.rdb, keys, digest, fingerprint, attempts).Int()
	return result == 1, err
}
