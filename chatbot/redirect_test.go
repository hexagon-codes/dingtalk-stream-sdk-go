package chatbot

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestWebhookRedirectDoesNotResendReply(t *testing.T) {
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var forwards int32
		downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&forwards, 1)
			_, _ = w.Write([]byte(`{"errcode":0}`))
		}))
		source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, downstream.URL, code) }))
		err := NewChatbotReplier().SimpleReplyText(context.Background(), source.URL, []byte("local"))
		source.Close()
		downstream.Close()
		if err == nil || atomic.LoadInt32(&forwards) != 0 {
			t.Errorf("status=%d downstream=%d err=%v", code, forwards, err)
		}
	}
}
