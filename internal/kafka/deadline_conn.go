package kafka

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// defaultKafkaReadTimeout bounds Kafka protocol operations that kafka-go does
// not give an explicit deadline (ApiVersions, metadata, offset lookup). The
// library clears the connection deadline before partition initialization and
// only sets one for message fetches, so a broker or CNI blackhole can leave a
// partition reader blocked forever while the consumer group heartbeat keeps
// the group Stable.
const defaultKafkaReadTimeout = 10 * time.Second

// newKafkaDialer returns a dialer whose connections always have a bounded
// read. An explicit SetReadDeadline from kafka-go still wins.
func newKafkaDialer(readTimeout time.Duration) *kafka.Dialer {
	if readTimeout <= 0 {
		readTimeout = defaultKafkaReadTimeout
	}
	netDialer := &net.Dialer{
		Timeout:   readTimeout,
		KeepAlive: 30 * time.Second,
	}
	return &kafka.Dialer{
		Timeout:   readTimeout,
		KeepAlive: 30 * time.Second,
		DualStack: true,
		DialFunc: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := netDialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return &deadlineConn{Conn: conn, defaultReadTimeout: readTimeout}, nil
		},
	}
}

// deadlineConn applies a default read deadline when the caller has not set
// one. It deliberately tracks only the read deadline: Kafka fetch paths set
// their own short deadlines, while protocol handshakes do not.
type deadlineConn struct {
	net.Conn
	defaultReadTimeout time.Duration

	mu       sync.Mutex
	explicit bool
}

func (c *deadlineConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	explicit := c.explicit
	if !explicit {
		_ = c.Conn.SetReadDeadline(time.Now().Add(c.defaultReadTimeout))
	}
	c.mu.Unlock()
	return c.Conn.Read(p)
}

func (c *deadlineConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.explicit = !t.IsZero()
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.explicit = !t.IsZero()
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}
