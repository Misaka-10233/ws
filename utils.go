package ws

import (
	"github.com/coder/websocket"
)

type Resp struct {
	Addr string
	Type websocket.MessageType
	Data []byte
}

type Req struct {
	Type websocket.MessageType
	Data []byte
}

type CallBack struct {
	OnConnect    func(*websocket.Conn)
	OnDisconnect func(*websocket.Conn)
}
