package websocket

import (
	"github.com/wiktortr/go-nimble/nimble"
	"go.uber.org/fx"
	"time"
)

const (
	Event   = "wsEvent"
	Msg     = "Msg"
	MsgType = "msgType"
	Close   = "close"
	Connect = "connect"
	Text    = "text"
	Binary  = "binary"
)

type WebSocket struct {
}

func (p *WebSocket) Key() string {
	return "ws"
}

func (p *WebSocket) Instantiate(reg nimble.Registry, params *nimble.ComponentParams) (nimble.ComponentImpl, error) {

	ssl := params.BoolDef("ssl", true)
	reconnect := params.BoolDef("reconnect", true)
	reconnectDelay := params.DurationDef("reconnectDelay", 5*time.Second)
	lifecycleEvents := params.BoolDef("lifecycleEvents", true)
	inputBuffSize := params.IntDef("inputBuffSize", 100)
	outputBuffSize := params.IntDef("outputBuffSize", 100)

	params.Values.Del("ssl")
	params.Values.Del("reconnect")
	params.Values.Del("reconnectDelay")
	params.Values.Del("lifecycleEvents")
	params.Values.Del("inputBuffSize")
	params.Values.Del("outputBuffSize")

	var finalUrl string

	if ssl {
		finalUrl = "wss://" + params.Name + params.Values.Encode()
	} else {
		finalUrl = "ws://" + params.Name + params.Values.Encode()
	}

	return &websocketImpl{
		url:             finalUrl,
		reconnect:       reconnect,
		reconnectDelay:  reconnectDelay,
		lifecycleEvents: lifecycleEvents,
		inboundChan:     make(chan *nimble.Message, inputBuffSize),
		outputChan:      make(chan *nimble.Message, outputBuffSize),
		logger:          reg.Logger(),
	}, nil
}

var Module = fx.Module(
	"nimble-websocket",
	nimble.AsComponent(func() nimble.Component {
		return &WebSocket{}
	}),
)
