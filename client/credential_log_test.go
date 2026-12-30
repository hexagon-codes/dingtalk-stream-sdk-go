package client

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/open-dingtalk/dingtalk-stream-sdk-go/logger"
)

type recordingLogger struct {
	mu       sync.Mutex
	messages []string
}

func (l *recordingLogger) Debugf(f string, a ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, fmt.Sprintf(f, a...))
}
func (*recordingLogger) Infof(string, ...interface{})    {}
func (*recordingLogger) Warningf(string, ...interface{}) {}
func (*recordingLogger) Errorf(string, ...interface{})   {}
func (*recordingLogger) Fatalf(string, ...interface{})   {}

func TestEndpointDebugLogOmitsCredentials(t *testing.T) {
	previous := logger.GetLogger()
	defer logger.SetLogger(previous)
	log := &recordingLogger{}
	logger.SetLogger(log)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"endpoint":"wss://example.invalid/stream","ticket":"private-local-ticket"}`)
	}))
	defer server.Close()
	c := NewStreamClient(WithAppCredential(NewAppCredentialConfig("local", "private-local-secret")), WithOpenApiHost(server.URL))
	if _, err := c.GetConnectionEndpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	for _, line := range log.messages {
		if strings.Contains(line, "private-local-secret") || strings.Contains(line, "private-local-ticket") {
			t.Error("debug logger received credential material")
		}
	}
}
