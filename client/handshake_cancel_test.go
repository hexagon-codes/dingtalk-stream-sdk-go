package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPendingHandshakeStopsWithoutPeerResponse(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%v", stop), func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/stream" {
					close(started)
					select {
					case <-r.Context().Done():
					case <-release:
					}
					return
				}
				if _, err := fmt.Fprintf(w, `{"endpoint":"ws://%s/stream","ticket":"unit"}`, r.Host); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			defer close(release)
			c := NewStreamClient(WithAppCredential(NewAppCredentialConfig("local", "test")), WithOpenApiHost(server.URL))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ret := make(chan error, 1)
			go func() { ret <- c.Start(ctx) }()
			select {
			case <-started:
			case err := <-ret:
				t.Fatal(err)
			case <-time.After(3 * time.Second):
				t.Fatal("handshake did not start")
			}
			if stop {
				go func() { WithAutoReconnect(false)(c); c.Close() }()
			} else {
				cancel()
			}
			select {
			case err := <-ret:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("blocked on handshake")
			}
		})
	}
}
