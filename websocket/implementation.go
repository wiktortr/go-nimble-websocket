package websocket

import (
	"context"
	"github.com/gorilla/websocket"
	"github.com/wiktortr/go-nimble/nimble"
	"go.uber.org/zap"
	"time"
)

type websocketConn interface {
	ReadMessage() (messageType int, p []byte, err error)
	WriteMessage(messageType int, data []byte) error
	Close() error
}

type websocketImpl struct {
	url             string
	reconnect       bool
	reconnectDelay  time.Duration
	lifecycleEvents bool
	inboundChan     chan *nimble.Message
	outputChan      chan *nimble.Message
	ctx             context.Context
	cancel          context.CancelFunc
	logger          *zap.Logger
}

func (m *websocketImpl) Start() {
	m.ctx, m.cancel = context.WithCancel(context.Background())
	go m.handleRobustConnection()
}

func (m *websocketImpl) Stop() {
	m.cancel()
}

func (m *websocketImpl) Inbound() chan *nimble.Message {
	return m.inboundChan
}

func (m *websocketImpl) Process(msg *nimble.Message) error {
	m.outputChan <- msg
	return nil
}

func (m *websocketImpl) handleRobustConnection() {

	for {
		select {
		case <-m.ctx.Done():
			m.logger.Info("Robust connection closed", zap.String("url", m.url))
			return
		default:

			// Try to connect to ws, if it fails then try again
			conn, err := m.connect()
			if err != nil {
				m.logger.Error("Failed to connect", zap.Error(err), zap.String("url", m.url))
				continue
			}

			connCtx, cancel := context.WithCancel(context.Background())

			go m.handleShutdown(cancel)
			go m.handleMessages(connCtx, cancel, conn)
			go m.handleOutputMessages(connCtx, conn)

			if m.lifecycleEvents {
				m.inboundChan <- nimble.NewMessageWH(nil, map[string]any{Event: Connect})
			}

			<-connCtx.Done()
			m.logger.Info("Connection closing...", zap.String("url", m.url))
			err = conn.Close()
			if err != nil {
				m.logger.Error("While closing error", zap.Error(err), zap.String("url", m.url))
			}
		}
	}
}

func (m *websocketImpl) connect() (websocketConn, error) {
	m.logger.Info("Connecting...", zap.String("url", m.url))

	conn, _, err := websocket.DefaultDialer.Dial(m.url, nil)
	if err != nil {
		m.logger.Error("Failed to connect, Retrying...", zap.Error(err), zap.String("url", m.url))
		time.Sleep(m.reconnectDelay)
		return nil, err
	}

	m.logger.Info("Connected", zap.String("url", m.url))

	return conn, nil
}

func (m *websocketImpl) handleMessages(ctx context.Context, cancel context.CancelFunc, conn websocketConn) {
	for {
		select {
		case <-ctx.Done():
			m.logger.Info("Stopped input message handler", zap.String("url", m.url))
			return
		default:
			_, msg, err := conn.ReadMessage()
			if err != nil {
				m.logger.Error("Failed to read message", zap.String("url", m.url), zap.Error(err))
				if m.lifecycleEvents {
					m.inboundChan <- nimble.NewMessageWH(nil, map[string]any{Event: Close})
				}
				cancel()
				continue
			}
			m.inboundChan <- nimble.NewMessageWH(msg, map[string]any{Event: Msg})
		}
	}
}

func (m *websocketImpl) handleOutputMessages(ctx context.Context, conn websocketConn) {
	for {
		select {
		case <-ctx.Done():
			m.logger.Info("Stopped output message handler", zap.String("url", m.url))
			return

		case msg := <-m.outputChan:

			payload, ok := msg.Payload.([]byte)
			if !ok {
				m.logger.Error("Cannot send message, payload is not a []byte", zap.String("url", m.url), zap.Any("msg", msg))
				continue
			}

			msgType := websocket.TextMessage
			if val, ok := msg.Headers[MsgType]; ok {
				if val == Binary {
					msgType = websocket.BinaryMessage
				}
			}

			m.logger.Info("Sending message", zap.ByteString("payload", payload), zap.String("url", m.url))
			err := conn.WriteMessage(msgType, payload)

			if err != nil {
				m.logger.Error("Failed to send message", zap.Error(err), zap.String("url", m.url), zap.Any("msg", msg))
			}
		}
	}
}

func (m *websocketImpl) handleShutdown(cancel context.CancelFunc) {
	<-m.ctx.Done()
	m.logger.Info("Shutting down connection(component stopped)...", zap.String("url", m.url))
	cancel()
}
