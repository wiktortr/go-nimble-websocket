package websocket

import (
	"context"
	"errors"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/wiktortr/go-nimble/nimble"
	"go.uber.org/zap"
	"testing"
	"time"
)

type mockConn struct {
	mock.Mock
}

func (m *mockConn) ReadMessage() (int, []byte, error) {
	args := m.Called()
	return args.Int(0), args.Get(1).([]byte), args.Error(2)
}

func (m *mockConn) WriteMessage(messageType int, data []byte) error {
	args := m.Called(messageType, data)
	return args.Error(0)
}

func (m *mockConn) Close() error {
	args := m.Called()
	return args.Error(0)
}

func TestWebSocketImpl_Start_CreatesContextAndStartsGoroutine(t *testing.T) {
	// given
	ws := &websocketImpl{
		logger:      zap.NewNop(),
		inboundChan: make(chan *nimble.Message, 1),
		outputChan:  make(chan *nimble.Message, 1),
	}

	// when
	ws.Start()

	// then
	assert.NotNil(t, ws.ctx)
	assert.NotNil(t, ws.cancel)
	ws.Stop()
}

func TestWebSocketImpl_Stop_CancelsContext(t *testing.T) {
	// given
	ws := &websocketImpl{
		logger:      zap.NewNop(),
		inboundChan: make(chan *nimble.Message, 1),
		outputChan:  make(chan *nimble.Message, 1),
	}
	ws.Start()

	// when
	ws.Stop()

	// then
	select {
	case <-ws.ctx.Done():
		assert.True(t, true)
	case <-time.After(100 * time.Millisecond):
		assert.Fail(t, "Context not canceled")
	}
}

func TestWebSocketImpl_Inbound_ReturnsInboundChan(t *testing.T) {
	// given
	ch := make(chan *nimble.Message, 1)
	ws := &websocketImpl{inboundChan: ch}

	// when
	result := ws.Inbound()

	// then
	assert.Equal(t, ch, result)
}

func TestWebSocketImpl_Process_SendsMessageToOutputChan(t *testing.T) {
	// given
	ch := make(chan *nimble.Message, 1)
	ws := &websocketImpl{outputChan: ch}
	msg := nimble.NewMessage([]byte("payload"))

	// when
	err := ws.Process(msg)

	// then
	assert.NoError(t, err)
	assert.Equal(t, msg, <-ch)
}

func TestWebSocketImpl_handleMessages_ReadsMessageAndSendsToInboundChan(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 50000*time.Millisecond)
	inbound := make(chan *nimble.Message, 2)
	conn := new(mockConn)
	ws := &websocketImpl{
		url:         "ws://test",
		inboundChan: inbound,
		logger:      zap.NewNop(),
	}
	conn.On("ReadMessage").Return(websocket.TextMessage, []byte("hello"), nil).Once()
	conn.On("ReadMessage").Return(websocket.TextMessage, []byte{}, errors.New("read error")).Once()

	// when
	go ws.handleMessages(ctx, cancel, conn)
	time.Sleep(100 * time.Millisecond)
	cancel()

	// then
	firstMsg := <-inbound
	assert.Equal(t, "hello", string(firstMsg.Payload.([]byte)))

}

func TestWebSocketImpl_handleMessages_StopsOnContextDone(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	inbound := make(chan *nimble.Message, 1)
	ws := &websocketImpl{
		url:         "ws://test",
		inboundChan: inbound,
		logger:      zap.NewNop(),
	}
	conn := new(mockConn)

	// when
	cancel()
	go ws.handleMessages(ctx, cancel, conn)
	time.Sleep(50 * time.Millisecond)

	// then
	assert.Len(t, inbound, 0)
}

func TestWebSocketImpl_handleOutputMessages_SendsTextAndBinaryMessages(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	output := make(chan *nimble.Message, 2)
	ws := &websocketImpl{
		url:        "ws://test",
		outputChan: output,
		logger:     zap.NewNop(),
	}
	conn := new(mockConn)
	conn.On("WriteMessage", websocket.TextMessage, []byte("txt")).Return(nil).Once()
	conn.On("WriteMessage", websocket.BinaryMessage, []byte("bin")).Return(nil).Once()

	// when
	output <- nimble.NewMessageWH([]byte("txt"), map[string]any{})
	output <- nimble.NewMessageWH([]byte("bin"), map[string]any{MsgType: Binary})
	go ws.handleOutputMessages(ctx, conn)
	time.Sleep(100 * time.Millisecond)
	cancel()
}

func TestWebSocketImpl_handleOutputMessages_PayloadNotByteSlice(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	output := make(chan *nimble.Message, 1)
	ws := &websocketImpl{
		url:        "ws://test",
		outputChan: output,
		logger:     zap.NewNop(),
	}
	conn := new(mockConn)
	output <- nimble.NewMessageWH("not bytes", map[string]any{})

	// when
	go ws.handleOutputMessages(ctx, conn)
	time.Sleep(50 * time.Millisecond)
	cancel()
}

func TestWebSocketImpl_handleOutputMessages_ErrorOnWriteMessage(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	output := make(chan *nimble.Message, 1)
	ws := &websocketImpl{
		url:        "ws://test",
		outputChan: output,
		logger:     zap.NewNop(),
	}
	conn := new(mockConn)
	conn.On("WriteMessage", websocket.TextMessage, []byte("fail")).Return(errors.New("fail")).Once()
	output <- nimble.NewMessageWH([]byte("fail"), map[string]any{})

	// when
	go ws.handleOutputMessages(ctx, conn)
	time.Sleep(50 * time.Millisecond)
	cancel()
}

func TestWebSocketImpl_handleShutdown_CancelsOnContextDone(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	ws := &websocketImpl{
		url:    "ws://test",
		ctx:    ctx,
		logger: zap.NewNop(),
	}
	canceled := false
	cancelFunc := func() { canceled = true }

	// when
	go ws.handleShutdown(cancelFunc)
	cancel()
	time.Sleep(50 * time.Millisecond)

	// then
	assert.True(t, canceled)
}
