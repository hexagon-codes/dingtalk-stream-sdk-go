package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/open-dingtalk/dingtalk-stream-sdk-go/card"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/chatbot"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/handler"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/logger"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/plugin"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/utils"
)

/**
 * @Author linya.jj
 * @Date 2023/3/22 14:23
 */

// ConnectionState 是单个客户端的连接回执，不包含票据或原始帧。
// Generation 在每次真正建立新连接时递增，同代断开后不再恢复；Sequence 在客户端内严格递增。
// 回调在内部锁外执行，接收方应忽略不大于已接收 Sequence 的迟到通知，不同客户端不能共用序号。
type ConnectionState struct {
	Generation uint64
	Sequence   uint64
	Connected  bool
}

type streamConnection struct {
	conn       *websocket.Conn
	generation uint64
	writeMutex sync.Mutex
}

// 同一连接的心跳与 ACK 共用写锁，不将旧帧写到后继连接。
func (connection *streamConnection) writeJSON(value interface{}) error {
	connection.writeMutex.Lock()
	defer connection.writeMutex.Unlock()
	return connection.conn.WriteJSON(value)
}

func (connection *streamConnection) writePing() error {
	connection.writeMutex.Lock()
	defer connection.writeMutex.Unlock()
	return connection.conn.WriteMessage(websocket.PingMessage, nil)
}

type frameConnectionContextKey struct{}

type frameConnectionContext struct {
	client     *StreamClient
	connection *streamConnection
}

type StreamClient struct {
	AppCredential *AppCredentialConfig
	UserAgent     *UserAgentConfig
	AutoReconnect bool // 运行中通过 WithAutoReconnect 修改，避免与连接循环发生未同步读写

	subscriptions map[string]map[string]handler.IFrameHandler

	connection             *streamConnection
	dialDone               chan struct{}
	cancelDial             context.CancelFunc
	generation             uint64
	sequence               uint64
	connectionStateHandler func(ConnectionState)
	mutex                  sync.Mutex
	extras                 map[string]string
	openApiHost            string
	proxy                  string
	keepAliveIdle          time.Duration
}

func NewStreamClient(options ...ClientOption) *StreamClient {
	cli := &StreamClient{
		keepAliveIdle: 120 * time.Second,
	}

	defaultOptions := []ClientOption{
		WithSubscription(utils.SubscriptionTypeKSystem, "disconnect", cli.OnDisconnect),
		WithSubscription(utils.SubscriptionTypeKSystem, "ping", cli.OnPing),
		WithUserAgent(NewDingtalkGoSDKUserAgent()),
		WithAutoReconnect(true),
	}

	for _, option := range defaultOptions {
		option(cli)
	}

	for _, option := range options {
		if option == nil {
			continue
		}

		option(cli)
	}

	return cli
}

// Start 建立连接；已有连接时不重复取票或产生新代次回执。
func (cli *StreamClient) Start(ctx context.Context) error {
	_, err := cli.start(ctx, nil)
	return err
}

// reconnectGeneration 非空时，仅该断开代次仍有资格建立后继连接。
func (cli *StreamClient) start(ctx context.Context, reconnectGeneration *uint64) (bool, error) {
	// 同一实例只保留一个建连者，等待者可独立取消。取票、握手期间允许关闭和查询状态。
	for {
		cli.mutex.Lock()
		if cli.connection != nil || (reconnectGeneration != nil && (cli.generation != *reconnectGeneration || !cli.AutoReconnect)) {
			cli.mutex.Unlock()
			return false, nil
		}
		done := cli.dialDone
		if done == nil {
			break
		}
		cli.mutex.Unlock()
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-done:
		}
	}
	dialCtx, cancel := context.WithCancel(ctx)
	cli.dialDone, cli.cancelDial = make(chan struct{}), cancel
	cli.mutex.Unlock()
	defer cancel()

	conn, err := cli.dial(dialCtx)
	cli.mutex.Lock()
	close(cli.dialDone)
	cli.dialDone, cli.cancelDial = nil, nil
	if dialCtx.Err() != nil {
		err = dialCtx.Err()
	}
	if err != nil || (reconnectGeneration != nil && (!cli.AutoReconnect || cli.generation != *reconnectGeneration)) {
		cli.mutex.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return false, err
	}
	cli.generation++
	connection := &streamConnection{conn: conn, generation: cli.generation}
	cli.connection = connection
	state, notify := cli.connectionStateLocked(true)
	cli.mutex.Unlock()

	logger.GetLogger().Infof("connect success, sessionId=[%s]", fmt.Sprint(connection.generation))
	publishConnectionState(notify, state)

	go cli.processLoop(connection)

	return true, nil
}

func (cli *StreamClient) dial(ctx context.Context) (*websocket.Conn, error) {
	endpoint, err := cli.GetConnectionEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	dialer := *websocket.DefaultDialer
	if cli.proxy != "" {
		proxyURL, err := url.Parse(cli.proxy)
		if err != nil {
			return nil, err
		}
		dialer.Proxy = http.ProxyURL(proxyURL)
	}

	// Gorilla 的 DialContext 在 TCP 建立后只设置截止时间，不会因调用方取消而中断握手读。
	// 只在握手期间跟踪底层连接，交给读循环前必须先撤销监听。
	var watchdog sync.WaitGroup
	done := make(chan struct{})
	defer func() { close(done); watchdog.Wait() }()
	watch := func(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
		return func(dialCtx context.Context, network, address string) (net.Conn, error) {
			c, err := dial(dialCtx, network, address)
			if err != nil {
				return nil, err
			}
			watchdog.Add(1)
			go func() {
				defer watchdog.Done()
				select {
				case <-ctx.Done():
					_ = c.Close()
				case <-done:
				}
			}()
			return c, nil
		}
	}
	dial := dialer.NetDialContext
	if dial == nil {
		if legacy := dialer.NetDial; legacy != nil {
			dial = func(_ context.Context, network, address string) (net.Conn, error) { return legacy(network, address) }
		} else {
			dial = (&net.Dialer{}).DialContext
		}
	}
	dialer.NetDialContext = watch(dial)
	if dialer.NetDialTLSContext != nil {
		dialer.NetDialTLSContext = watch(dialer.NetDialTLSContext)
	}
	conn, resp, err := dialer.DialContext(ctx, fmt.Sprintf("%s?ticket=%s", endpoint.Endpoint, endpoint.Ticket), nil)
	if err != nil && resp != nil {
		_ = resp.Body.Close()
	}
	return conn, err
}

func (cli *StreamClient) processLoop(connection *streamConnection) {
	defer func() {
		if err := recover(); err != nil {
			logger.GetLogger().Errorf("connection process panic due to unknown reason, error=[%s]", err)
		}
		cli.closeConnection(connection)
		cli.mutex.Lock()
		reconnect := cli.AutoReconnect && cli.generation == connection.generation && cli.connection == nil
		cli.mutex.Unlock()
		if reconnect {
			go cli.reconnect(connection.generation)
		}
	}()

	readChan := make(chan []byte, 1)
	pongChan := make(chan struct{}, 1)
	done := make(chan struct{})
	var doneOnce sync.Once
	signalDone := func() {
		doneOnce.Do(func() { close(done) })
	}
	defer signalDone()

	connection.conn.SetPongHandler(func(appData string) error {
		select {
		case pongChan <- struct{}{}:
		default:
		}
		return nil
	})
	//开始启动协程读数据
	go func() {
		for {
			messageType, message, err := connection.conn.ReadMessage()
			if err != nil {
				logger.GetLogger().Errorf("connection process read message error: messageType=[%d] message=[%s] error=[%s]", messageType, string(message), err)
				cli.closeConnection(connection)
				signalDone()
				return
			}
			if messageType == websocket.TextMessage {
				select {
				case readChan <- message:
				case <-done:
					return
				}
			}
		}
	}()

	//循环处理事件
	for {
		timer := time.NewTimer(cli.keepAliveIdle)
		select {
		case msg, ok := <-readChan:
			timer.Stop()
			if ok {
				go cli.processDataFrame(connection, msg)
			} else {
				logger.GetLogger().Errorf("connection process is closed")
				return
			}
		case <-timer.C:
			e := connection.writePing()
			if e != nil {
				logger.GetLogger().Errorf("connection write ping message error: error=[%s]", e)
				return
			}
			go func() {
				select {
				case <-pongChan:
					return
				case <-time.After(5 * time.Second):
					logger.GetLogger().Errorf("ping time out, connection is closing")
					cli.closeConnection(connection)
					signalDone()
					return
				case <-done:
					return
				}
			}()
		case <-done:
			timer.Stop()
			return
		}
	}
}

func (cli *StreamClient) processDataFrame(connection *streamConnection, rawData []byte) {
	defer func() {
		if err := recover(); err != nil {
			logger.GetLogger().Errorf("connection processDataFrame panic, error=[%s]", err)
		}
	}()

	dataFrame, err := payload.DecodeDataFrame(rawData)
	if err != nil {
		logger.GetLogger().Errorf("connection process decode data frame error: length=[%d] error=[%s]", len(rawData), err)
		return
	}

	if dataFrame == nil || dataFrame.Headers == nil {
		logger.GetLogger().Errorf("connection processDataFrame dataFrame nil.")
		return
	}

	var dataAck *payload.DataFrameResponse
	frameHandler, err := cli.GetHandler(dataFrame.Type, dataFrame.GetTopic())
	if err != nil || frameHandler == nil {
		// 没有注册handler，返回404
		dataAck = payload.NewDataFrameResponse(payload.DataFrameResponseStatusCodeKHandlerNotFound)
	} else {
		ctx := context.WithValue(context.Background(), frameConnectionContextKey{}, frameConnectionContext{client: cli, connection: connection})
		dataAck, err = frameHandler(ctx, dataFrame)

		if err != nil && dataAck == nil {
			dataAck = payload.NewErrorDataFrameResponse(err)
		}
	}

	if dataAck == nil {
		dataAck = payload.NewSuccessDataFrameResponse()
	}

	if dataAck.GetHeader(payload.DataFrameHeaderKMessageId) == "" {
		dataAck.SetHeader(payload.DataFrameHeaderKMessageId, dataFrame.GetMessageId())
	}

	if dataAck.GetHeader(payload.DataFrameHeaderKContentType) == "" {
		dataAck.SetHeader(payload.DataFrameHeaderKContentType, payload.DataFrameContentTypeKJson)
	}

	errSend := connection.writeJSON(dataAck)
	sentBytes, _ := json.Marshal(dataAck)
	logger.GetLogger().Debugf("[wire] [websocket] local => remote:\n%s", string(sentBytes))

	if errSend != nil {
		logger.GetLogger().Errorf("connection processDataFrame send response error: error=[%s]", errSend)
	}
}

// Close 关闭调用时的当前连接；重复调用不重复产生断开回执。
// 自动重连策略保持不变，停止实例时应先使用 WithAutoReconnect(false)。
func (cli *StreamClient) Close() {
	cli.mutex.Lock()
	if cli.cancelDial != nil {
		cli.cancelDial()
	}
	connection := cli.connection
	cli.mutex.Unlock()
	cli.closeConnection(connection)
}

func (cli *StreamClient) closeConnection(connection *streamConnection) {
	if connection == nil {
		return
	}
	cli.mutex.Lock()
	if cli.connection != connection {
		cli.mutex.Unlock()
		return
	}
	cli.connection = nil
	state, notify := cli.connectionStateLocked(false)
	cli.mutex.Unlock()
	if err := connection.conn.Close(); err != nil {
		logger.GetLogger().Errorf("StreamClient close. error=[%s]", err)
	}
	publishConnectionState(notify, state)
}

func (cli *StreamClient) connectionStateLocked(connected bool) (ConnectionState, func(ConnectionState)) {
	cli.sequence++
	return ConnectionState{Generation: cli.generation, Sequence: cli.sequence, Connected: connected}, cli.connectionStateHandler
}

func publishConnectionState(handler func(ConnectionState), state ConnectionState) {
	if handler == nil {
		return
	}
	defer func() {
		if recover() != nil {
			logger.GetLogger().Errorf("connection state handler panicked")
		}
	}()
	handler(state)
}

func (cli *StreamClient) reconnect(generation uint64) {
	defer func() {
		if err := recover(); err != nil {
			logger.GetLogger().Errorf("reconect panic due to unknown reason. error=[%s]", err)
		}
	}()

	for {
		started, err := cli.start(context.Background(), &generation)
		if err != nil {
			logger.GetLogger().Errorf("StreamClient reconnect error. error=[%s]", err)
			time.Sleep(time.Second * 3)
		} else if started {
			logger.GetLogger().Infof("StreamClient reconnect success")
			return
		} else {
			return
		}
	}

}

func (cli *StreamClient) GetHandler(stype, stopic string) (handler.IFrameHandler, error) {
	subs := cli.subscriptions[stype]
	if subs == nil || subs[stopic] == nil {
		return nil, errors.New("HandlerNotRegistedForTypeTopic_" + stype + "_" + stopic)
	}

	return subs[stopic], nil
}

func (cli *StreamClient) CheckConfigValid() error {
	if err := cli.AppCredential.Valid(); err != nil {
		return err
	}

	if err := cli.UserAgent.Valid(); err != nil {
		return err
	}

	if cli.subscriptions == nil {
		return errors.New("subscriptionsNil")
	}

	for ttype, subs := range cli.subscriptions {
		if _, ok := utils.SubscriptionTypeSet[ttype]; !ok {
			return errors.New("UnKnownSubscriptionType_" + ttype)
		}

		if len(subs) <= 0 {
			return errors.New("NoHandlersRegistedForType_" + ttype)
		}

		for ttopic, h := range subs {
			if h == nil {
				return errors.New("HandlerNilForTypeTopic_" + ttype + "_" + ttopic)
			}
		}
	}

	return nil
}

func (cli *StreamClient) GetConnectionEndpoint(ctx context.Context) (*payload.ConnectionEndpointResponse, error) {
	if err := cli.CheckConfigValid(); err != nil {
		return nil, err
	}

	requestModel := payload.ConnectionEndpointRequest{
		ClientId:      cli.AppCredential.ClientId,
		ClientSecret:  cli.AppCredential.ClientSecret,
		UserAgent:     cli.UserAgent.UserAgent,
		Subscriptions: make([]*payload.SubscriptionModel, 0),
		Extras:        cli.extras,
	}
	if localIp, err := utils.GetFirstLanIP(); err == nil {
		requestModel.LocalIP = localIp
	}

	for ttype, subs := range cli.subscriptions {
		for ttopic := range subs {
			requestModel.Subscriptions = append(requestModel.Subscriptions, &payload.SubscriptionModel{
				Type:  ttype,
				Topic: ttopic,
			})
		}
	}

	requestJsonBody, _ := json.Marshal(requestModel)

	var targetHost string
	if len(cli.openApiHost) == 0 {
		targetHost = utils.DefaultOpenApiHost
	} else {
		targetHost = cli.openApiHost
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetHost+utils.GetConnectionEndpointAPIUrl, bytes.NewReader(requestJsonBody))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	var transport http.RoundTripper
	if len(cli.proxy) == 0 {
		transport = http.DefaultTransport
	} else {
		proxyURL, err := url.Parse(cli.proxy)

		if err != nil {
			return nil, err
		}
		transport = &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
		}
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second, //设置超时，包含connection时间、任意重定向时间、读取response body时间
	}

	logger.GetLogger().Debugf("[wire] [http] local => remote:\n%s %s %s\nHost: %s\n%s\n\n%s",
		req.Method, req.URL.RequestURI(), req.Proto, req.Host,
		utils.DumpHeaders(req.Header), requestJsonBody)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return nil, utils.ErrorFromHttpResponseBody(resp)
	}

	responseJsonBody, err := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	logger.GetLogger().Debugf("[wire] [http] remote => localhost:\n%s %s\n%s\n\n%s",
		resp.Proto, resp.Status,
		utils.DumpHeaders(resp.Header), responseJsonBody)

	endpoint := &payload.ConnectionEndpointResponse{}

	if err := json.Unmarshal(responseJsonBody, endpoint); err != nil {
		return nil, err
	}

	if err := endpoint.Valid(); err != nil {
		return nil, err
	}

	return endpoint, nil
}

func (cli *StreamClient) OnDisconnect(ctx context.Context, df *payload.DataFrame) (*payload.DataFrameResponse, error) {
	logger.GetLogger().Debugf("StreamClient.OnDisconnect")

	connection, err := cli.frameConnection(ctx)
	if err != nil {
		return nil, err
	}
	if connection != nil {
		cli.closeConnection(connection)
	} else {
		cli.Close()
	}
	return nil, nil
}

func (cli *StreamClient) OnPing(ctx context.Context, df *payload.DataFrame) (*payload.DataFrameResponse, error) {
	dfPong := payload.NewDataFrameAckPong(df.GetMessageId())
	dfPong.Data = df.Data

	return dfPong, nil
}

// 返回正常数据包
func (cli *StreamClient) SendDataFrameResponse(ctx context.Context, resp *payload.DataFrameResponse) error {
	if resp == nil {
		return errors.New("SendDataFrameResponseError_ResponseNil")
	}

	connection, err := cli.frameConnection(ctx)
	if err != nil {
		return err
	}
	if connection == nil {
		cli.mutex.Lock()
		connection = cli.connection
		cli.mutex.Unlock()
	}
	if connection == nil {
		logger.GetLogger().Errorf("SendDataFrameResponse error, conn nil, maybe disconnected.")
		return errors.New("disconnected")
	}
	return connection.writeJSON(resp)
}

func (cli *StreamClient) frameConnection(ctx context.Context) (*streamConnection, error) {
	if ctx == nil {
		return nil, nil
	}
	frame, exists := ctx.Value(frameConnectionContextKey{}).(frameConnectionContext)
	if !exists {
		return nil, nil
	}
	if frame.client != cli {
		return nil, errors.New("frame context belongs to another stream client")
	}
	return frame.connection, nil
}

// 通用注册函数
func (cli *StreamClient) RegisterRouter(stype, stopic string, frameHandler handler.IFrameHandler) {
	if cli.subscriptions == nil {
		cli.subscriptions = make(map[string]map[string]handler.IFrameHandler)
	}

	if _, ok := cli.subscriptions[stype]; !ok {
		cli.subscriptions[stype] = make(map[string]handler.IFrameHandler)
	}

	cli.subscriptions[stype][stopic] = frameHandler
}

// callback类型注册函数
func (cli *StreamClient) RegisterCallbackRouter(topic string, frameHandler handler.IFrameHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKCallback, topic, frameHandler)
}

// 聊天机器人的注册函数
func (cli *StreamClient) RegisterChatBotCallbackRouter(messageHandler chatbot.IChatBotMessageHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKCallback, payload.BotMessageCallbackTopic, chatbot.NewDefaultChatBotFrameHandler(messageHandler).OnEventReceived)
}

// AI插件的注册函数
func (cli *StreamClient) RegisterPluginCallbackRouter(messageHandler plugin.IPluginMessageHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKCallback, payload.PluginMessageCallbackTopic, plugin.NewDefaultPluginFrameHandler(messageHandler).OnEventReceived)
}

// 互动卡片的注册函数
func (cli *StreamClient) RegisterCardCallbackRouter(messageHandler card.ICardCallbackHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKCallback, payload.CardInstanceCallbackTopic, card.NewDefaultPluginFrameHandler(messageHandler).OnEventReceived)
}

// 事件类型的注册函数
func (cli *StreamClient) RegisterEventRouter(topic string, frameHandler handler.IFrameHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKEvent, topic, frameHandler)
}

// 所有事件的注册函数
func (cli *StreamClient) RegisterAllEventRouter(frameHandler handler.IFrameHandler) {
	cli.RegisterRouter(utils.SubscriptionTypeKEvent, "*", frameHandler)
}
