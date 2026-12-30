package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/utils"
)

type localStreamPeer struct {
	conn     *websocket.Conn
	received chan *payload.DataFrameResponse
}

// 夹具提供真实本地取票及 WebSocket；不向外部平台发送任何请求。
type localStreamFixture struct {
	server   *httptest.Server
	accepted chan *localStreamPeer
	requests int32
	mu       sync.Mutex
	peers    []*localStreamPeer
}

func newLocalStreamFixture(t *testing.T) *localStreamFixture {
	t.Helper()
	f := &localStreamFixture{accepted: make(chan *localStreamPeer, 8)}
	upgrader := websocket.Upgrader{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == utils.GetConnectionEndpointAPIUrl {
			atomic.AddInt32(&f.requests, 1)
			_ = json.NewEncoder(w).Encode(payload.ConnectionEndpointResponse{
				Endpoint: "ws" + strings.TrimPrefix(f.server.URL, "http") + "/stream",
				Ticket:   "local-test-ticket",
			})
			return
		}
		if r.URL.Path != "/stream" {
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		peer := &localStreamPeer{conn: conn, received: make(chan *payload.DataFrameResponse, 8)}
		f.mu.Lock()
		f.peers = append(f.peers, peer)
		f.mu.Unlock()
		f.accepted <- peer
		for {
			var response payload.DataFrameResponse
			if conn.ReadJSON(&response) != nil {
				return
			}
			peer.received <- &response
		}
	}))
	t.Cleanup(func() {
		f.mu.Lock()
		for _, peer := range f.peers {
			_ = peer.conn.Close()
		}
		f.mu.Unlock()
		f.server.Close()
	})
	return f
}

func (f *localStreamFixture) client(t *testing.T, reconnect bool, stateHandler func(ConnectionState)) *StreamClient {
	t.Helper()
	cli := NewStreamClient(
		WithAppCredential(NewAppCredentialConfig("local-client", "local-secret")),
		WithOpenApiHost(f.server.URL),
		WithAutoReconnect(reconnect),
		WithConnectionStateHandler(stateHandler),
	)
	t.Cleanup(func() {
		WithAutoReconnect(false)(cli)
		cli.Close()
	})
	return cli
}

func receivePeer(t *testing.T, f *localStreamFixture) *localStreamPeer {
	t.Helper()
	select {
	case peer := <-f.accepted:
		return peer
	case <-time.After(5 * time.Second):
		t.Fatal("local WebSocket connection was not accepted")
		return nil
	}
}

func receiveState(t *testing.T, states <-chan ConnectionState, want ConnectionState) {
	t.Helper()
	select {
	case got := <-states:
		if got != want {
			t.Fatalf("connection state = %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("connection state was not received: %+v", want)
	}
}

func receiveResponse(t *testing.T, peer *localStreamPeer, messageID string) {
	t.Helper()
	select {
	case response := <-peer.received:
		if response.GetHeader(payload.DataFrameHeaderKMessageId) != messageID {
			t.Fatalf("response message id = %q, want %q", response.GetHeader(payload.DataFrameHeaderKMessageId), messageID)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("response was not received on its own connection: %s", messageID)
	}
}

func localFrame(topic, messageID string) *payload.DataFrame {
	return &payload.DataFrame{
		Type: utils.SubscriptionTypeKSystem,
		Headers: payload.DataFrameHeader{
			payload.DataFrameHeaderKTopic:     topic,
			payload.DataFrameHeaderKMessageId: messageID,
		},
	}
}

func TestConnectionStateReconnectWithoutSystemPing(t *testing.T) {
	for _, failure := range []string{"read_failure", "system_disconnect"} {
		t.Run(failure, func(t *testing.T) {
			fixture := newLocalStreamFixture(t)
			states := make(chan ConnectionState, 8)
			callbackErrors := make(chan error, 4)
			var cli *StreamClient
			cli = fixture.client(t, true, func(state ConnectionState) {
				// 通过公开发送 API 重入，回调不得持有客户端内部锁。
				if state.Connected {
					response := payload.NewSuccessDataFrameResponse()
					response.SetHeader(payload.DataFrameHeaderKMessageId, fmt.Sprintf("connected-%d", state.Generation))
					callbackErrors <- cli.SendDataFrameResponse(context.Background(), response)
				}
				states <- state
			})
			if err := cli.Start(context.Background()); err != nil {
				t.Fatalf("initial Start: %v", err)
			}
			first := receivePeer(t, fixture)
			receiveState(t, states, ConnectionState{Generation: 1, Sequence: 1, Connected: true})
			receiveResponse(t, first, "connected-1")
			if failure == "read_failure" {
				_ = first.conn.Close()
			} else if err := first.conn.WriteJSON(localFrame("disconnect", "disconnect-1")); err != nil {
				t.Fatalf("write system disconnect: %v", err)
			}
			receiveState(t, states, ConnectionState{Generation: 1, Sequence: 2, Connected: false})
			second := receivePeer(t, fixture)
			receiveState(t, states, ConnectionState{Generation: 2, Sequence: 3, Connected: true})
			receiveResponse(t, second, "connected-2")
			for i := 0; i < 2; i++ {
				if err := <-callbackErrors; err != nil {
					t.Fatalf("connected callback could not use its connection: %v", err)
				}
			}
			if got := atomic.LoadInt32(&fixture.requests); got != 2 {
				t.Fatalf("endpoint requests = %d, want exactly two established generations", got)
			}
		})
	}
}

func TestConnectionStateStaleGenerationAndClientIsolation(t *testing.T) {
	fixtureA := newLocalStreamFixture(t)
	fixtureB := newLocalStreamFixture(t)
	statesA := make(chan ConnectionState, 8)
	statesB := make(chan ConnectionState, 8)
	a := fixtureA.client(t, false, func(state ConnectionState) { statesA <- state })
	b := fixtureB.client(t, false, func(state ConnectionState) { statesB <- state })
	frameContexts := make(chan context.Context, 2)
	a.RegisterRouter(utils.SubscriptionTypeKSystem, "local-noop", func(ctx context.Context, frame *payload.DataFrame) (*payload.DataFrameResponse, error) {
		frameContexts <- ctx
		return payload.NewSuccessDataFrameResponse(), nil
	})
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	firstA := receivePeer(t, fixtureA)
	receiveState(t, statesA, ConnectionState{Generation: 1, Sequence: 1, Connected: true})
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	peerB := receivePeer(t, fixtureB)
	receiveState(t, statesB, ConnectionState{Generation: 1, Sequence: 1, Connected: true})
	a.mutex.Lock()
	oldConnection := a.conn
	oldLifecycle := a.lifecycleCtx
	a.mutex.Unlock()
	if err := firstA.conn.WriteJSON(localFrame("local-noop", "old-frame")); err != nil {
		t.Fatal(err)
	}
	var oldContext context.Context
	select {
	case oldContext = <-frameContexts:
	case <-time.After(5 * time.Second):
		t.Fatal("SDK did not provide a frame callback context")
	}
	receiveResponse(t, firstA, "old-frame")
	a.Close()
	receiveState(t, statesA, ConnectionState{Generation: 1, Sequence: 2, Connected: false})
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	secondA := receivePeer(t, fixtureA)
	receiveState(t, statesA, ConnectionState{Generation: 2, Sequence: 3, Connected: true})
	if _, err := a.OnDisconnect(oldContext, localFrame("disconnect", "late-disconnect")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.OnDisconnect(oldContext, localFrame("disconnect", "foreign-disconnect")); err == nil {
		t.Fatal("foreign frame context must not close B's connection")
	}
	if err := b.SendDataFrameResponse(oldContext, payload.NewSuccessDataFrameResponse()); err == nil {
		t.Fatal("foreign frame context must not send through B's connection")
	}
	if err := a.SendDataFrameResponse(oldContext, payload.NewSuccessDataFrameResponse()); err == nil {
		t.Fatal("late response incorrectly used the current connection")
	}
	// 将已冻结的旧帧在换代后同步组装，确保内部 ACK 也不会发往新连接。
	a.processDataFrameForConnection(oldConnection, localFrame("local-noop", "late-internal-ack").Encode())
	// 旧循环即使迟到请求重连，也不得关掉新连接或再次取票。
	WithAutoReconnect(true)(a)
	a.reconnect(oldLifecycle)
	for _, target := range []struct {
		cli     *StreamClient
		peer    *localStreamPeer
		message string
	}{{a, secondA, "current-A"}, {b, peerB, "current-B"}} {
		response := payload.NewSuccessDataFrameResponse()
		response.SetHeader(payload.DataFrameHeaderKMessageId, target.message)
		if err := target.cli.SendDataFrameResponse(context.Background(), response); err != nil {
			t.Fatalf("current connection did not survive old generation: %v", err)
		}
		receiveResponse(t, target.peer, target.message)
	}
	if requestsA, requestsB := atomic.LoadInt32(&fixtureA.requests), atomic.LoadInt32(&fixtureB.requests); requestsA != 2 || requestsB != 1 {
		t.Fatalf("unexpected cross-generation/client reconnect: A=%d B=%d", requestsA, requestsB)
	}
	select {
	case state := <-statesA:
		t.Fatalf("old generation changed A's new state: %+v", state)
	case state := <-statesB:
		t.Fatalf("A changed B's state: %+v", state)
	default:
	}
}
