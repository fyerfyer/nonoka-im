package imdata

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// A claim without a confirmed OpenFGA write is only a short lease. If the
	// process crashes between ClaimShare and the tuple write, the next send can
	// retry within a couple of minutes instead of leaving the file unshared for
	// the lifetime of a long dedup marker.
	defaultFileShareClaimTTL = 2 * time.Minute
	// Once the tuple write succeeded, remember the (file, topic) share for a
	// day so repeated sends do not keep clearing the global authz cache.
	defaultFileShareTTL = 24 * time.Hour
)

// FileShareClaims deduplicates attachment topic shares. OpenFGA's write path
// clears the process-wide authorization cache, so re-sending the same image to
// the same topic must not repeat the tuple write. The claim starts as a short
// crash-safe lease and is extended after the tuple write succeeds.
type FileShareClaims struct {
	redis      redis.UniversalClient
	claimTTL   time.Duration
	confirmTTL time.Duration
}

func NewFileShareClaims(redisClient redis.UniversalClient) *FileShareClaims {
	return &FileShareClaims{
		redis: redisClient, claimTTL: defaultFileShareClaimTTL, confirmTTL: defaultFileShareTTL,
	}
}

func (c *FileShareClaims) key(fileID, topic string) string {
	return "im:file:share:{" + fileID + "}:" + topic
}

// ClaimShare atomically marks the (file, topic) pair with a short lease. A
// missing Redis client or a transient error fails open: the caller performs
// the authorization write.
func (c *FileShareClaims) ClaimShare(ctx context.Context, fileID, topic string) (bool, error) {
	if c == nil || c.redis == nil {
		return true, nil
	}
	claimed, err := c.redis.SetNX(ctx, c.key(fileID, topic), "1", c.claimTTL).Result()
	if err != nil {
		return false, err
	}
	return claimed, nil
}

// ConfirmShare extends a claimed pair after the OpenFGA write succeeded. A
// failure only shortens the dedup window; the tuple is already durable.
func (c *FileShareClaims) ConfirmShare(ctx context.Context, fileID, topic string) {
	if c == nil || c.redis == nil {
		return
	}
	confirmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = c.redis.Set(confirmCtx, c.key(fileID, topic), "1", c.confirmTTL).Err()
}

// ReleaseShare removes a claim after the authorization write failed, allowing
// the next send to retry. It uses a detached context so a canceled request does
// not leave a false claim behind for the full TTL.
func (c *FileShareClaims) ReleaseShare(ctx context.Context, fileID, topic string) {
	if c == nil || c.redis == nil {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = c.redis.Del(releaseCtx, c.key(fileID, topic)).Err()
}
