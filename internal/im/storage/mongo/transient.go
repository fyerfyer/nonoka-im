package mongostore

import (
	"errors"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/fyerfyer/nonoka-im/internal/transient"
)

// mongoTransientCodes are the server error codes that indicate a retryable
// availability condition: primary stepdown, replset state change, shutdown, or
// a network timeout. They match the driver's retryable-read/write set.
var mongoTransientCodes = []int32{
	6,     // HostUnreachable
	7,     // HostNotFound
	89,    // NetworkTimeout
	91,    // ShutdownInProgress
	134,   // ReadConcernMajorityNotAvailableYet
	189,   // PrimarySteppedDown
	262,   // ExceededTimeLimit
	9001,  // SocketException
	10107, // NotWritablePrimary
	11600, // InterruptedAtShutdown
	11602, // InterruptedDueToReplStateChange
	13435, // NotPrimaryNoSecondaryOk
	13436, // NotPrimaryOrSecondary
}

// markTransient tags Mongo availability failures with the shared sentinel so
// the Kafka consumer can retry them without importing a storage driver. It
// leaves duplicate-key and data errors untouched: those are message problems,
// not infrastructure outages.
func markTransient(err error) error {
	if err == nil || transient.Is(err) {
		return err
	}
	if mongo.IsTimeout(err) || mongo.IsNetworkError(err) || hasTransientMongoCode(err) {
		return transient.Mark(err)
	}
	return err
}

func hasTransientMongoCode(err error) bool {
	var serverErr mongo.ServerError
	if !errors.As(err, &serverErr) {
		return false
	}
	for _, code := range mongoTransientCodes {
		if serverErr.HasErrorCode(int(code)) {
			return true
		}
	}
	return serverErr.HasErrorLabel("TransientTransactionError") ||
		serverErr.HasErrorLabel("RetryableWriteError") ||
		serverErr.HasErrorLabel("NetworkTimeoutError") ||
		serverErr.HasErrorLabel("ExceededTimeLimitError")
}
