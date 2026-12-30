package plugin

import (
	"context"
	"encoding/json"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
	"testing"
)

func TestParseRequestUsesOriginalJSONBody(t *testing.T) {
	req := GraphRequest{Body: `{"name":"local","count":7}`}
	var body struct {
		Name  string
		Count int
	}
	if err := req.ParseRequest(&body); err != nil || body.Name != "local" || body.Count != 7 {
		t.Fatalf("body=%+v err=%v", body, err)
	}
}

func TestGraphHandlerPreservesExplicitStatusAndMissingResult(t *testing.T) {
	df := &payload.DataFrame{Data: `{"requestLine":{"uri":"/test?x=1"}}`}
	for _, code := range []int{0, 404} {
		h := NewDefaultPluginFrameHandler(func(_ context.Context, r *GraphRequest) (*GraphResponse, error) {
			if r.RequestLine.Path != "/test" {
				t.Errorf("path=%s", r.RequestLine.Path)
			}
			return &GraphResponse{StatusLine: GraphStatusLine{Code: code, Reason: "custom"}}, nil
		})
		ack, err := h.OnEventReceived(context.Background(), df)
		if err != nil {
			t.Fatal(err)
		}
		var body CallbackResponse
		if err := json.Unmarshal([]byte(ack.Data), &body); err != nil {
			t.Fatal(err)
		}
		var projected struct{ Response GraphResponse }
		if err := json.Unmarshal([]byte(ack.Data), &projected); err != nil {
			t.Fatal(err)
		}
		want := code
		if want == 0 {
			want = 200
		}
		if projected.Response.StatusLine.Code != want {
			t.Errorf("status=%d want=%d", projected.Response.StatusLine.Code, want)
		}
	}
	h := NewDefaultPluginFrameHandler(func(context.Context, *GraphRequest) (*GraphResponse, error) { return nil, nil })
	defer func() {
		if recover() != nil {
			t.Error("nil callback response panicked")
		}
	}()
	if _, err := h.OnEventReceived(context.Background(), df); err == nil {
		t.Error("nil response accepted")
	}
}
