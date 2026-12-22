package connectors

import (
	"context"
	"errors"
	"strings"
	"sync"

	domaininference "github.com/myceldb/mycel/internal/inference/model"
)

type FakeConnector struct {
	mu                sync.Mutex
	Text              string
	Vector            []float64
	Err               error
	EmbedHits         int
	ChatHits          int
	LastChatRequest   ChatRequest
	fixtureAttempts   map[string]int
	fixtureStats      map[string]FakeFixtureStat
	fixtureGeneration uint64
}

func (f *FakeConnector) Embed(ctx context.Context, req EmbeddingRequest) (EmbeddingResponse, error) {
	if err := ctx.Err(); err != nil {
		return EmbeddingResponse{}, err
	}
	f.mu.Lock()
	f.EmbedHits++
	vector := append([]float64(nil), f.Vector...)
	err := f.Err
	f.mu.Unlock()
	if err != nil {
		return EmbeddingResponse{ProviderRequestID: "fake"}, err
	}
	fixture, configured, fixtureErr := f.selectFakeFixture(req)
	if fixtureErr != nil {
		return EmbeddingResponse{ProviderRequestID: "fake-fixture"}, fixtureErr
	}
	if configured {
		return f.executeFakeFixture(ctx, req, fixture)
	}
	if len(vector) == 0 {
		if strings.HasPrefix(strings.TrimSpace(req.Model.ProviderModelName), "mycel/token-basis-v1") {
			dimensions := req.Model.EmbeddingDims
			if dimensions == 0 {
				dimensions = tokenBasisDimensions(req.Model.ProviderModelName)
			}
			if dimensions == 0 {
				dimensions = 8
			}
			vector, err = tokenBasisV1(req.Input, dimensions)
			if err != nil {
				return EmbeddingResponse{ProviderRequestID: "fake"}, err
			}
		} else {
			vector = []float64{1, 0, 0}
		}
	}
	in := EstimateTokens(req.Input)
	return EmbeddingResponse{Vector: vector, ProviderRequestID: "fake", Usage: domaininference.Usage{InputTokens: in, TotalTokens: in, TokenCountSource: "estimated"}}, nil
}

func (f *FakeConnector) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	if err := ctx.Err(); err != nil {
		return ChatResponse{}, err
	}
	f.mu.Lock()
	f.ChatHits++
	f.LastChatRequest = cloneChatRequest(req)
	text := strings.TrimSpace(f.Text)
	err := f.Err
	f.mu.Unlock()
	if err != nil {
		return ChatResponse{ProviderRequestID: "fake"}, err
	}
	if text == "" {
		parts := make([]string, 0, len(req.Messages))
		for _, msg := range req.Messages {
			parts = append(parts, strings.TrimSpace(msg.Content))
			for _, part := range msg.Parts {
				if strings.EqualFold(part.Type, "text") {
					parts = append(parts, strings.TrimSpace(part.Text))
				}
			}
		}
		text = strings.TrimSpace(strings.Join(parts, "\n\n"))
	}
	if text == "" {
		text = "fake response"
	}
	in := int64(0)
	for _, msg := range req.Messages {
		in += EstimateTokens(msg.Content)
		for _, part := range msg.Parts {
			if strings.EqualFold(part.Type, "text") {
				in += EstimateTokens(part.Text)
			}
		}
	}
	out := EstimateTokens(text)
	resp := ChatResponse{Text: text, ProviderRequestID: "fake", Usage: domaininference.Usage{InputTokens: in, OutputTokens: out, TotalTokens: in + out, TokenCountSource: "estimated"}}
	if strings.EqualFold(req.Parameters.ResponseFormat, "json") || strings.EqualFold(req.Parameters.ResponseFormat, "json_object") {
		resp.JSON = map[string]any{"text": text}
	}
	return resp, nil
}

func (f *FakeConnector) Calls() (embed int, chat int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.EmbedHits, f.ChatHits
}

func (f *FakeConnector) LastChat() ChatRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return cloneChatRequest(f.LastChatRequest)
}

func cloneChatRequest(req ChatRequest) ChatRequest {
	out := req
	out.Messages = make([]domaininference.Message, 0, len(req.Messages))
	for _, msg := range req.Messages {
		clonedMsg := domaininference.Message{Role: msg.Role, Content: msg.Content, Parts: make([]domaininference.MessagePart, 0, len(msg.Parts))}
		for _, part := range msg.Parts {
			clonedPart := domaininference.MessagePart{Type: part.Type, Text: part.Text}
			if part.Image != nil {
				image := *part.Image
				image.Data = append([]byte(nil), part.Image.Data...)
				clonedPart.Image = &image
			}
			clonedMsg.Parts = append(clonedMsg.Parts, clonedPart)
		}
		out.Messages = append(out.Messages, clonedMsg)
	}
	return out
}

func NewFakeError(code string, retryable bool, message string) error {
	return ConnectorError{Code: code, Retryable: retryable, Err: errors.New(message)}
}
