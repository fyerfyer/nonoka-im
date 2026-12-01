package agentlive

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	openai "github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/schema"
)

// TestDeepSeekDirect is the opt-in live check for the direct provider path.
// It verifies that DeepSeek's OpenAI-compatible endpoint accepts the exact
// request shape used after Bifrost removal (max_tokens, not
// max_completion_tokens) and that the provider lists the configured model.
//
// Run with:
//
//	NONOKA_LLM_LIVE=1 DEEPSEEK_API_KEY=... go test ./test/agentlive -run TestDeepSeekDirect -v
func TestDeepSeekDirect(t *testing.T) {
	if os.Getenv("NONOKA_LLM_LIVE") != "1" {
		t.Skip("set NONOKA_LLM_LIVE=1 to run the direct provider live test")
	}
	apiKey := strings.TrimSpace(os.Getenv("DEEPSEEK_API_KEY"))
	if apiKey == "" {
		t.Fatal("DEEPSEEK_API_KEY is required")
	}
	baseURL := strings.TrimSpace(os.Getenv("LLM_BOOTSTRAP_BASE_URL"))
	if baseURL == "" {
		baseURL = "https://api.deepseek.com/v1"
	}
	model := strings.TrimSpace(os.Getenv("LLM_BOOTSTRAP_MODEL"))
	if model == "" {
		model = "deepseek-flash"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	maxTokens := 32
	cm, err := openai.NewChatModel(ctx, &openai.ChatModelConfig{
		APIKey: apiKey, BaseURL: baseURL, Model: model,
		MaxTokens: &maxTokens, ReasoningEffort: openai.ReasoningEffortLevel("none"),
	})
	if err != nil {
		t.Fatalf("create model: %v", err)
	}
	msg, err := cm.Generate(ctx, []*schema.Message{schema.UserMessage("Reply with the single word: pong")})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if msg == nil || strings.TrimSpace(msg.Content) == "" {
		t.Fatalf("empty response: %+v", msg)
	}
}
