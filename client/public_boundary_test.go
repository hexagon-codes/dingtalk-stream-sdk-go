package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWaitingStartHonorsOwnCancellation(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	c := NewStreamClient(WithAutoReconnect(false), WithAppCredential(NewAppCredentialConfig("local", "test")), WithOpenApiHost(server.URL))
	leadCtx, cancelLead := context.WithCancel(context.Background())
	defer cancelLead()
	first := make(chan error, 1)
	go func() { first <- c.Start(leadCtx) }()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	second := make(chan error, 1)
	go func() { second <- c.Start(ctx) }()
	var got error
	select {
	case got = <-second:
		if !errors.Is(got, context.Canceled) {
			t.Errorf("cancelled waiter: %v", got)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("cancelled Start remained blocked behind another caller")
	}
	cancelLead()
	close(release)
	<-first
	c.Close()
}

func TestConnectedCallbackMayReenterStart(t *testing.T) {
	fixture := newLocalStreamFixture(t)
	var c *StreamClient
	completed := make(chan error, 1)
	c = fixture.client(t, false, func(s ConnectionState) {
		if !s.Connected {
			return
		}
		result := make(chan error, 1)
		go func() { result <- c.Start(context.Background()) }()
		select {
		case err := <-result:
			completed <- err
		case <-time.After(200 * time.Millisecond):
			completed <- errors.New("callback still holds the start lock")
		}
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}
