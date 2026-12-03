package service

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/authn"

	jwt5 "github.com/golang-jwt/jwt/v5"
)

// VerifyBotSend is called by the HTTP auth middleware for bot credentials.
func (s *AgentHTTP) VerifyBotSend(ctx context.Context, claims map[string]any) error {
	mapped := jwt5.MapClaims(claims)
	agentID, ok1 := authn.Int64(mapped, "agent_id")
	botID, ok2 := authn.Int64(mapped, "user_id")
	topic, ok3 := authn.String(mapped, "topic")
	if !ok1 || !ok2 || !ok3 || mapped["scope"] != "agent:send" {
		return domain.ErrAgentNotFound
	}
	return s.agents.VerifyBotSend(ctx, agentID, botID, topic)
}
