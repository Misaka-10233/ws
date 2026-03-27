package ws

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/sync/errgroup"
)

type WsClient struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	rwMutex sync.RWMutex

	url string

	conn *websocket.Conn

	state State

	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	writeTimeout      time.Duration
	readTimeout       time.Duration

	writeQue chan Req
	msgCh    chan Resp

	callBack CallBack
}

func NewWsClient(url string,
	parent context.Context,
	callBack CallBack,
	options ...func(*WsClient),
) *WsClient {
	ctx, cancel := context.WithCancel(parent)
	wsc := &WsClient{
		ctx:               ctx,
		cancel:            cancel,
		rwMutex:           sync.RWMutex{},
		url:               url,
		conn:              nil,
		state:             StateDisconnected,
		heartbeatInterval: 5 * time.Second,
		heartbeatTimeout:  1 * time.Second,
		writeTimeout:      1 * time.Second,
		readTimeout:       1 * time.Second,
		msgCh:             make(chan Resp, 16),
		writeQue:          make(chan Req, 16),
		callBack:          callBack,
	}
	for _, option := range options {
		option(wsc)
	}
	wsc.wg.Go(func() { wsc.connectLoop() })
	return wsc
}

func GetClientMsgChan(wsc *WsClient) chan Resp {
	return wsc.msgCh
}

func (wsc *WsClient) connectLoop() {
	backoff := time.Second
	for {
		conn, _, err := websocket.Dial(wsc.ctx, wsc.url, nil)
		if err != nil {
			log.Println("websocket client dial failed:", err)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		wsc.setClientState(StateConnected)
		log.Println("websocket client connected to", wsc.url)

		wsc.setConn(conn)
		backoff = time.Second

		// 启动读和心跳
		eg, childCtx := errgroup.WithContext(wsc.ctx)
		eg.Go(func() error {
			return wsc.readLoop(childCtx)
		})
		eg.Go(func() error {
			return wsc.heartbeatLoop(childCtx)
		})
		eg.Go(func() error {
			return wsc.writeLoop(childCtx)
		})

		if wsc.callBack.OnConnect != nil {
			wsc.callBack.OnConnect(wsc.conn)
		}

		err = eg.Wait()
		if err != nil {
			if errors.Is(err, context.Canceled) {
				log.Printf("websocket client connection stopped normally: %v", err)
				break
			} else {
				log.Println("websocket client connection lost:", err)
			}
		}
		wsc.setClientState(StateDisconnected)
		if wsc.callBack.OnDisconnect != nil {
			wsc.callBack.OnDisconnect(wsc.conn)
		}
		getConn := wsc.getConn()
		if getConn != nil {
			getConn.Close(websocket.StatusInternalError, "reconnect")
		}
		wsc.clearConn()
	}
}

func (wsc *WsClient) Write(msgType websocket.MessageType, msg []byte) {
	select {
	case wsc.writeQue <- Req{
		Type: msgType,
		Data: msg,
	}:
	default:
		log.Println("websocket client write queue is full, newest message is dropped")
	}
}

func (wsc *WsClient) setConn(conn *websocket.Conn) {
	wsc.rwMutex.Lock()
	defer wsc.rwMutex.Unlock()
	wsc.conn = conn
}

func (wsc *WsClient) readLoop(ctx context.Context) error {
	for {
		conn := wsc.getConn()
		if conn == nil && !errors.Is(ctx.Err(), context.Canceled) {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		msgType, message, err := conn.Read(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Println("websocket client read failed:", err)
			return err
		}

		select {
		case wsc.msgCh <- Resp{
			Addr: wsc.url,
			Type: msgType,
			Data: message,
		}:
		default:
		}
	}
}

func (wsc *WsClient) writeLoop(ctx context.Context) error {
	for {
		conn := wsc.getConn()
		if conn == nil && !errors.Is(ctx.Err(), context.Canceled) {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-wsc.writeQue:
			ctxTimeout, cancel := context.WithTimeout(ctx, wsc.writeTimeout)
			err := conn.Write(ctxTimeout, msg.Type, msg.Data)
			cancel()

			if err != nil {
				log.Println("websocket client write failed:", err)
				return err
			}
		}
	}
}

func (wsc *WsClient) heartbeatLoop(ctx context.Context) error {
	ticker := time.NewTicker(wsc.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}

		ctxTimeout, cancel := context.WithTimeout(ctx, wsc.heartbeatTimeout)
		conn := wsc.getConn()
		if conn == nil {
			cancel()
			return errors.New("websocket connection is nil")
		}
		err := conn.Ping(ctxTimeout)
		cancel()
		if err != nil {
			log.Println("websocket client heartbeat failed:", err)
			return err
		}
	}
}

func (wsc *WsClient) clearConn() {
	wsc.rwMutex.Lock()
	defer wsc.rwMutex.Unlock()
	wsc.conn = nil
}

func (wsc *WsClient) getConn() *websocket.Conn {
	wsc.rwMutex.RLock()
	defer wsc.rwMutex.RUnlock()
	return wsc.conn
}

var once sync.Once

func (wsc *WsClient) Close() {
	wsc.cancel()
	wsc.wg.Wait()
	getConn := wsc.getConn()
	if getConn != nil {
		getConn.Close(websocket.StatusNormalClosure, "closed")
	}
	once.Do(func() {
		close(wsc.msgCh)
	})
	wsc.clearConn()
}
