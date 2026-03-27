package ws

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/sync/errgroup"
)

type connection struct {
	addr     string
	conn     *websocket.Conn
	writeQue chan Req
}

type WsServer struct {
	ctx    context.Context
	cancel context.CancelFunc

	rwMutex sync.RWMutex

	url string

	conn map[string]*connection

	writeTimeout      time.Duration
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration

	writeQueSize int
	msgChanSize  int

	msgChan chan Resp

	callBack CallBack
}

func NewWsServer(url string, parent context.Context, callBack CallBack, opts ...func(*WsServer)) *WsServer {
	ctx, cancel := context.WithCancel(parent)
	wss := &WsServer{
		ctx:               ctx,
		cancel:            cancel,
		rwMutex:           sync.RWMutex{},
		url:               url,
		conn:              make(map[string]*connection),
		writeTimeout:      1 * time.Second,
		heartbeatInterval: 5 * time.Second,
		heartbeatTimeout:  1 * time.Second,
		writeQueSize:      16,
		msgChanSize:       16,
		callBack:          callBack,
	}
	for _, opt := range opts {
		opt(wss)
	}
	wss.msgChan = make(chan Resp, wss.msgChanSize)
	return wss
}

func (wss *WsServer) Run(opts *websocket.AcceptOptions) error {
	defer wss.close()
	mux := http.NewServeMux()
	handshake := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 执行 WebSocket 握手
		newConn, err := websocket.Accept(w, r, opts)
		if err != nil {
			log.Println("websocket server accept connection from ", r.RemoteAddr, "failed: ", err)
			return
		}
		log.Println("websocket server accepted new connection from", r.RemoteAddr)

		// 检查请求地址是否已连接
		wss.rwMutex.Lock()
		if _, exists := wss.conn[r.RemoteAddr]; exists {
			wss.rwMutex.Unlock()
			newConn.Close(websocket.StatusPolicyViolation, "already connected")
			log.Println("websocket server already has a connection from", r.RemoteAddr)
			return
		}
		newConnection := &connection{
			addr:     r.RemoteAddr,
			conn:     newConn,
			writeQue: make(chan Req, wss.writeQueSize),
		}
		wss.conn[r.RemoteAddr] = newConnection
		wss.rwMutex.Unlock()

		// 异步处理连接逻辑
		go func() {
			// 确保连接断开后，状态重置为断开，并清理资源
			defer func() {
				if wss.callBack.OnDisconnect != nil {
					wss.callBack.OnDisconnect(newConn)
				}
				wss.rwMutex.Lock()
				if conn, exists := wss.conn[r.RemoteAddr]; exists {
					close(conn.writeQue)
					delete(wss.conn, r.RemoteAddr)
				}
				wss.rwMutex.Unlock()
				log.Println("websocket server connection from", r.RemoteAddr, "closed")
			}()

			if wss.callBack.OnConnect != nil {
				wss.callBack.OnConnect(newConn)
			}
			err := wss.connectLoop(newConnection)
			log.Println("websocket loop exited:", err)
		}()
	})
	healthCheck := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/ws", handshake)
	mux.HandleFunc("/health", healthCheck)
	server := &http.Server{
		Addr:              wss.url,
		Handler:           mux,
		ReadHeaderTimeout: 1 * time.Second,
	}
	errCh := make(chan error)
	go func() {
		log.Println("websocket server starting on", wss.url)
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	var err error
	select {
	case err = <-errCh:
	case <-wss.ctx.Done():
		err = wss.ctx.Err()
	}
	_ = server.Shutdown(context.Background())
	if errors.Is(err, context.Canceled) {
		log.Println("websocket server context canceled")
		return nil
	}
	log.Println("websocket server error:", err)
	return err
}

func (wss *WsServer) GetAllConnections() []string {
	wss.rwMutex.RLock()
	defer wss.rwMutex.RUnlock()
	addrs := make([]string, 0, len(wss.conn))
	for addr := range wss.conn {
		addrs = append(addrs, addr)
	}
	return addrs
}

func (wss *WsServer) GetMsgChan() chan Resp {
	wss.rwMutex.RLock()
	defer wss.rwMutex.RUnlock()
	return wss.msgChan
}

func (wss *WsServer) connectLoop(conn *connection) error {
	eg, ctx := errgroup.WithContext(wss.ctx)
	eg.Go(func() error {
		return wss.readLoop(conn, ctx)
	})
	eg.Go(func() error {
		return wss.writeLoop(conn, ctx)
	})
	eg.Go(func() error {
		return wss.heartbeatLoop(conn, ctx)
	})
	err := eg.Wait()
	return err
}

func (wss *WsServer) readLoop(connection *connection, ctx context.Context) error {
	for {
		msgType, msg, err := connection.conn.Read(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case wss.msgChan <- Resp{
			Addr: connection.addr,
			Type: msgType,
			Data: msg,
		}:
		}
	}
}

func (wss *WsServer) WriteTo(addr string, msgType websocket.MessageType, msg []byte) {
	wss.rwMutex.RLock()
	connection, exists := wss.conn[addr]
	if !exists {
		wss.rwMutex.RUnlock()
		log.Println("websocket server has no connection from", addr)
		return
	}
	wss.rwMutex.RUnlock()

	select {
	case connection.writeQue <- Req{
		Type: msgType,
		Data: msg,
	}:
	default:
		log.Println("websocket server write queue is full, newest message is dropped")
	}
}

func (wss *WsServer) WriteToAll(msgType websocket.MessageType, msg []byte) {
	// 获取所有连接的副本
	wss.rwMutex.RLock()
	conns := make([]*connection, 0, len(wss.conn))
	for _, c := range wss.conn {
		conns = append(conns, c)
	}
	wss.rwMutex.RUnlock()

	eg, _ := errgroup.WithContext(wss.ctx)
	for _, conn := range conns {
		lconn := conn
		eg.Go(func() error {
			select {
			case lconn.writeQue <- Req{
				Type: msgType,
				Data: msg,
			}:
				return nil
			default:
				log.Println("websocket server write queue of ", conn.addr, " is full, newest message is dropped")
				return nil
			}
		})
	}
	err := eg.Wait()
	if err != nil {
		log.Println("websocket server write to all failed:", err)
	}
}

func (wss *WsServer) writeLoop(connection *connection, ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-connection.writeQue:
			if !ok {
				log.Println("websocket server write queue is closed")
				return nil
			}
			ctxTimeout, cancel := context.WithTimeout(ctx, wss.writeTimeout)
			err := connection.conn.Write(ctxTimeout, msg.Type, msg.Data)
			cancel()
			if err != nil {
				log.Println("websocket server write failed:", err)
				return err
			}
		}
	}
}

func (wss *WsServer) heartbeatLoop(connection *connection, ctx context.Context) error {
	ticker := time.NewTicker(wss.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}

		ctxTimeout, cancel := context.WithTimeout(ctx, wss.heartbeatTimeout)
		err := connection.conn.Ping(ctxTimeout)
		cancel()
		if err != nil {
			log.Println("websocket server heartbeat failed:", err)
			return err
		}
	}
}

func (wss *WsServer) close() {
	wss.cancel()
	wss.rwMutex.Lock()
	for _, connection := range wss.conn {
		connection.conn.Close(websocket.StatusNormalClosure, "server closed")
	}
	wss.rwMutex.Unlock()
}
