package kafka

// Dead-letter conventions shared by every Kafka consumer in the project.
// The original key and value are preserved; metadata travels in headers so a
// replay can restore the message without guessing its origin.
const (
	DLQSuffix        = "-dlq"
	RetryCountHeader = "x-retry-count"
	DLQReasonHeader  = "x-dlq-reason"
	DLQTimeHeader    = "x-dlq-time"

	// DLQClassHeader records why a message was dead-lettered. Only messages
	// with class "transient" are eligible for automatic replay; poison
	// messages stay in the DLQ for inspection.
	DLQClassHeader    = "x-dlq-class"
	DLQClassTransient = "transient"
	DLQClassPoison    = "poison"

	// Source location of the original message. Replays preserve these so an
	// operator can trace a message back to the partition/offset that first
	// failed.
	DLQSourceTopicHeader     = "x-dlq-source-topic"
	DLQSourcePartitionHeader = "x-dlq-source-partition"
	DLQSourceOffsetHeader    = "x-dlq-source-offset"

	// Replay bookkeeping.
	DLQReplayCountHeader = "x-dlq-replay-count"
	DLQReplayTimeHeader  = "x-dlq-replay-time"
	DLQParkTimeHeader    = "x-dlq-parked-time"
	DLQParkReasonHeader  = "x-dlq-park-reason"
)
