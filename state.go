package ws

type State int

const (
	StateConnected = iota
	StateDisconnected
)

func (wsc *WsClient) setClientState(state State) {
	wsc.rwMutex.Lock()
	defer wsc.rwMutex.Unlock()
	wsc.state = state
}

func (wsc *WsClient) GetClientState() State {
	wsc.rwMutex.RLock()
	defer wsc.rwMutex.RUnlock()
	return wsc.state
}
