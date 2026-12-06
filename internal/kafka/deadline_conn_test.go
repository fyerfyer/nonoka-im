package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestDeadlineConnBoundsReadWithoutExplicitDeadline(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	conn := &deadlineConn{Conn: client, defaultReadTimeout: 30 * time.Millisecond}
	start := time.Now()
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("Read returned nil error; want timeout")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("Read error = %v, want network timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Read took %s, default deadline was not applied", elapsed)
	}
}

func TestDeadlineConnHonorsExplicitReadDeadline(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	conn := &deadlineConn{Conn: client, defaultReadTimeout: time.Second}
	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	start := time.Now()
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("Read returned nil error; want timeout")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("Read error = %v, want network timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Read took %s, explicit deadline was not honored", elapsed)
	}
}

func TestNewKafkaDialerWrapsConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			accepted <- conn
		}
	}()

	dialer := newKafkaDialer(50 * time.Millisecond)
	conn, err := dialer.DialFunc(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("DialFunc: %v", err)
	}
	defer conn.Close()
	if _, ok := conn.(*deadlineConn); !ok {
		t.Fatalf("connection type = %T, want *deadlineConn", conn)
	}
	select {
	case peer := <-accepted:
		peer.Close()
	case <-time.After(time.Second):
		t.Fatal("listener did not accept connection")
	}
}

func TestDeadlineConnClearsExplicitDeadline(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	conn := &deadlineConn{Conn: client, defaultReadTimeout: 30 * time.Millisecond}
	if err := conn.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}
	start := time.Now()
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("Read returned nil error; want timeout")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Read took %s, default deadline was not restored", elapsed)
	}
}
