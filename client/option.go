package client

import (
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/handler"
	"time"
)

/**
 * @Author linya.jj
 * @Date 2023/3/22 14:48
 */

type ClientOption func(*StreamClient)

// WithConnectionStateHandler 设置仅属于该客户端的连接回执。
// 回调在内部锁外同步执行，应及时返回，并按 Sequence 丢弃迟到回执。
// 回执不包含票据或凭据；不设置时保持原有调用方式。
func WithConnectionStateHandler(handler func(ConnectionState)) ClientOption {
	return func(c *StreamClient) {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		c.connectionStateHandler = handler
	}
}

// WithAutoReconnect 同步更新重连策略；关闭策略不会主动关闭当前连接。
func WithAutoReconnect(autoReconnect bool) ClientOption {
	return func(c *StreamClient) {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		c.AutoReconnect = autoReconnect
	}
}

func WithAppCredential(cred *AppCredentialConfig) ClientOption {
	return func(c *StreamClient) {
		c.AppCredential = cred
	}
}

func WithSubscription(stype, stopic string, frameHandler handler.IFrameHandler) ClientOption {
	return func(c *StreamClient) {
		c.RegisterRouter(stype, stopic, frameHandler)
	}
}

func WithKeepAlive(keepAliveIdle time.Duration) ClientOption {
	return func(client *StreamClient) {
		if keepAliveIdle >= 3*time.Second {
			client.keepAliveIdle = keepAliveIdle
		}
	}
}

func WithUserAgent(ua *UserAgentConfig) ClientOption {
	return func(c *StreamClient) {
		if ua.Valid() != nil {
			ua = NewDingtalkGoSDKUserAgent()
		}

		c.UserAgent = ua
	}
}

func WithExtras(extras map[string]string) ClientOption {
	return func(c *StreamClient) {
		c.extras = extras
	}
}

func WithOpenApiHost(host string) ClientOption {
	return func(c *StreamClient) {
		c.openApiHost = host
	}
}

func WithProxy(proxy string) ClientOption {
	return func(c *StreamClient) {
		c.proxy = proxy
	}
}
