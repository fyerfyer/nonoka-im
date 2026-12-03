package sdk

import (
	"sync"
	"testing"
	"time"
)

func TestClientCloseIsIdempotentAndWaitsForBackgroundGoroutines(t *testing.T) {
	client, err := New(Config{
		BaseURL:     "http://127.0.0.1:1",
		TokenSource: StaticToken("token"),
		Realtime: RealtimeConfig{
			DispatcherWorkers: 2,
			DispatcherQueue:   8,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, func() bool {
		client.Realtime.mu.Lock()
		defer client.Realtime.mu.Unlock()
		return len(client.Realtime.subs) == 1
	})

	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- client.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Close returned %v", err)
		}
	}

	select {
	case <-client.Realtime.pumpDone:
	default:
		t.Fatal("Realtime pump did not exit before Close returned")
	}
	select {
	case <-client.loopDone:
	default:
		t.Fatal("dispatch loop did not exit before Close returned")
	}
	if !waitForWaitGroup(&client.dispatcher.done, time.Second) {
		t.Fatal("dispatcher workers did not exit before Close returned")
	}
	if state := client.Realtime.Stats().State; state != "closed" {
		t.Fatalf("realtime state = %q, want closed", state)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
}

func TestClientCloseIsBoundedWhenCallbackBlocks(t *testing.T) {
	client, err := New(Config{
		BaseURL:     "http://127.0.0.1:1",
		TokenSource: StaticToken("token"),
		Realtime: RealtimeConfig{
			DispatcherWorkers: 1,
			DispatcherQueue:   8,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	client.closeTimeout = 200 * time.Millisecond

	waitUntil(t, time.Second, func() bool {
		client.Realtime.mu.Lock()
		defer client.Realtime.mu.Unlock()
		return len(client.Realtime.subs) == 1
	})

	conversation := client.Conversations.Get("p2p_1_2")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	conversation.SetOnMessage(func(*Message) {
		started <- struct{}{}
		<-release
	})
	client.Realtime.emit(RealtimeEvent{
		Type:    RealtimeMessage,
		Message: &Message{Topic: "p2p_1_2", TopicSeq: 1},
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("callback did not start")
	}

	begin := time.Now()
	if err := client.Close(); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
	if elapsed := time.Since(begin); elapsed > time.Second {
		t.Fatalf("Close blocked for %v with a blocked callback", elapsed)
	}

	begin = time.Now()
	if err := client.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if elapsed := time.Since(begin); elapsed > 500*time.Millisecond {
		t.Fatalf("idempotent Close took %v, want an immediate return", elapsed)
	}

	close(release)
	if !waitForWaitGroup(&client.dispatcher.done, time.Second) {
		t.Fatal("dispatcher worker did not exit after the callback was released")
	}
}
