package chatbot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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
		// 回复是一次外部投递，重定向不能隐式重发原消息。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}

	if resp.StatusCode != http.StatusOK {
		return utils.ErrorFromHttpResponseBody(resp)
	}

	// HTTP 成功不代表业务接收。兼容旧的空成功响应，不因读取失败自动重发。
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("chatbot reply outcome unknown: %w", err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	var ack struct {
		Code json.Number `json:"errcode"`
	}
	if err := json.Unmarshal(body, &ack); err != nil || ack.Code == "" {
		return fmt.Errorf("chatbot reply outcome unknown: invalid acknowledgement")
	}
	if ack.Code != "0" {
		return fmt.Errorf("chatbot reply rejected: errcode=%s", ack.Code)
	}
	return nil
}
