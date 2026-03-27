package ws

import "time"

func ClientWithHeartbeatInterval(heartbeatInterval time.Duration) func(*WsClient) {
	return func(wm *WsClient) {
		wm.heartbeatInterval = heartbeatInterval
	}
}

func ClientWithHeartbeatTimeout(heartbeatTimeout time.Duration) func(*WsClient) {
	return func(wm *WsClient) {
		wm.heartbeatTimeout = heartbeatTimeout
	}
}

func ClientWithWriteTimeout(writeTimeout time.Duration) func(*WsClient) {
	return func(wm *WsClient) {
		wm.writeTimeout = writeTimeout
	}
}

func ClientWithReadTimeout(readTimeout time.Duration) func(*WsClient) {
	return func(wm *WsClient) {
		wm.readTimeout = readTimeout
	}
}

func ClientWithWriteQueSize(size int) func(*WsClient) {
	return func(wm *WsClient) {
		wm.writeQue = make(chan Req, size)
	}
}

func ClientWithMsgChanSize(size int) func(*WsClient) {
	return func(wm *WsClient) {
		wm.msgCh = make(chan Resp, size)
	}
}

func ServerWithWriteTimeout(writeTimeout time.Duration) func(*WsServer) {
	return func(wm *WsServer) {
		wm.writeTimeout = writeTimeout
	}
}

func ServerWithWriteQueSize(size int) func(*WsServer) {
	return func(wm *WsServer) {
		wm.writeQueSize = size
	}
}

func ServerWithMsgChanSize(size int) func(*WsServer) {
	return func(wm *WsServer) {
		wm.msgChanSize = size
	}
}

func ServerWithHeartbeatInterval(heartbeatInterval time.Duration) func(*WsServer) {
	return func(wm *WsServer) {
		wm.heartbeatInterval = heartbeatInterval
	}
}

func ServerWithHeartbeatTimeout(heartbeatTimeout time.Duration) func(*WsServer) {
	return func(wm *WsServer) {
		wm.heartbeatTimeout = heartbeatTimeout
	}
}
