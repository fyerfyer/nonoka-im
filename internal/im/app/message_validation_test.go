package app

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

func TestMessageServiceRejectsClientServerOnlyType(t *testing.T) {
	svc := &MessageService{Producer: &testProducer{}, Authorizer: testAuthorizer{}}
	_, err := svc.Send(context.Background(), SendRequest{
		ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeAgentCard, ClientMsgID: "card",
		Content: []byte(`{"approval_id":1}`),
	})
	if !errors.Is(err, ErrUnsupportedMessageType) {
		t.Fatalf("client agent card error = %v, want ErrUnsupportedMessageType", err)
	}
}

func TestMessageServiceRejectsReservedVoiceType(t *testing.T) {
	svc := &MessageService{Producer: &testProducer{}, Authorizer: testAuthorizer{}}
	_, err := svc.Send(context.Background(), SendRequest{
		ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeVoice, ClientMsgID: "voice",
	})
	if !errors.Is(err, ErrUnsupportedMessageType) {
		t.Fatalf("client voice error = %v, want ErrUnsupportedMessageType", err)
	}
}

func TestMessageServiceAllowsTrustedServerType(t *testing.T) {
	producer := &testProducer{}
	svc := &MessageService{Producer: producer, Authorizer: testAuthorizer{}}
	_, err := svc.Send(context.Background(), SendRequest{
		ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeAgentCard, ClientMsgID: "card",
		Content: []byte(`{"approval_id":1}`), AllowServerTypes: true,
	})
	if err != nil {
		t.Fatalf("trusted server card rejected: %v", err)
	}
	if producer.sent == nil {
		t.Fatal("trusted card was not produced")
	}
}

func TestMessageServiceValidatesMediaContent(t *testing.T) {
	svc := &MessageService{Producer: &testProducer{}, Authorizer: testAuthorizer{}}
	cases := []struct {
		name    string
		content string
	}{
		{name: "empty", content: ``},
		{name: "not json", content: `not-json`},
		{name: "missing file and url", content: `{"name":"x"}`},
		{name: "path injection", content: `{"file_id":"../etc/passwd"}`},
		{name: "bad url scheme", content: `{"url":"javascript:alert(1)"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Send(context.Background(), SendRequest{
				ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeImage, ClientMsgID: tc.name,
				Content: []byte(tc.content),
			})
			if !errors.Is(err, ErrInvalidMessageContent) {
				t.Fatalf("error = %v, want ErrInvalidMessageContent", err)
			}
		})
	}
}

func TestMessageServiceAcceptsURLOnlyMedia(t *testing.T) {
	producer := &testProducer{}
	svc := &MessageService{Producer: producer, Authorizer: testAuthorizer{}}
	_, err := svc.Send(context.Background(), SendRequest{
		ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeImage, ClientMsgID: "image",
		Content: []byte(`{"url":"https://example.com/p.png"}`),
	})
	if err != nil {
		t.Fatalf("valid URL image rejected: %v", err)
	}
	if producer.sent == nil {
		t.Fatal("valid URL image was not produced")
	}
}
