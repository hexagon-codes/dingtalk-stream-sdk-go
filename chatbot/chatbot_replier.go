package chatbot

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/open-dingtalk/dingtalk-stream-sdk-go/utils"
)

type ChatbotReplier struct {
}

func NewChatbotReplier() *ChatbotReplier {
	return &ChatbotReplier{}
}

func (r *ChatbotReplier) SimpleReplyText(ctx context.Context, sessionWebhook string, content []byte) error {
	requestBody := map[string]interface{}{
		"msgtype": "text",
		"text": map[string]interface{}{
			"content": string(content),
		},
	}
	return r.ReplyMessage(ctx, sessionWebhook, requestBody)
}

func (r *ChatbotReplier) SimpleReplyMarkdown(ctx context.Context, sessionWebhook string, title, content []byte) error {
	requestBody := map[string]interface{}{
		"msgtype": "markdown",
		"markdown": map[string]interface{}{
			"title": string(title),
			"text":  string(content),
		},
	}
	return r.ReplyMessage(ctx, sessionWebhook, requestBody)
}

func (r *ChatbotReplier) ReplyMessage(ctx context.Context, sessionWebhook string, requestBody map[string]interface{}) error {
	requestJsonBody, err := json.Marshal(requestBody)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sessionWebhook, bytes.NewReader(requestJsonBody))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "*/*")

	httpClient := &http.Client{
		Transport: http.DefaultTransport,
		Timeout:   5 * time.Second,
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}

	if resp.StatusCode != http.StatusOK {
		return utils.ErrorFromHttpResponseBody(resp)
	}

	// 平台已确认成功，关闭连接的结果不能使调用方重复投递。
	_ = resp.Body.Close()
	return nil
}
