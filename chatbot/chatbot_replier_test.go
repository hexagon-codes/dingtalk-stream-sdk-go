package chatbot

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestReplyAcknowledgement(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"errcode":0,"errmsg":"ok"}`, ""},
		{"", ""},
		{`{"errcode":40035,"errmsg":"invalid parameter"}`, "errcode=40035"},
		{`{"errcode":"40035"}`, "errcode=40035"},
		{`{"errcode":`, "outcome unknown"},
		{`{}`, "outcome unknown"},
	} {
		var sends int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			atomic.AddInt32(&sends, 1)
			_, _ = io.WriteString(w, tc.body)
		}))
		err := NewChatbotReplier().SimpleReplyText(context.Background(), server.URL, []byte("hello"))
		server.Close()
		if atomic.LoadInt32(&sends) != 1 || (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("body=%q sends=%d err=%v", tc.body, sends, err)
		}
	}
}
