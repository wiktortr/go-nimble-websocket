package websocket

import (
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/wiktortr/go-nimble/nimble"
	"go.uber.org/zap"
	"testing"
	"time"
)

type mockRegistry struct {
	mock.Mock
}

func (m *mockRegistry) Logger() *zap.Logger {
	return zap.NewNop()
}

func (m *mockRegistry) Instantiate(uri string) (nimble.ComponentImpl, error) {
	args := m.Called(uri)
	return args.Get(0).(nimble.ComponentImpl), args.Error(1)
}

func (m *mockRegistry) RegisterRoute(_ *nimble.Route) error {
	return m.Called().Error(0)
}

func (m *mockRegistry) Start() error {
	return m.Called().Error(0)
}

func (m *mockRegistry) Stop() error {
	return m.Called().Error(0)
}

func TestWebSocket_Key(t *testing.T) {
	// given
	ws := &WebSocket{}

	// when
	key := ws.Key()

	// then
	assert.Equal(t, "ws", key)
}

func TestWebSocket_Instantiate_SslTrue_GenerateWssUrl(t *testing.T) {
	// given
	reg := &mockRegistry{}
	params, err := nimble.ParseParams("ws://example.com?ssl=true")
	assert.NoError(t, err)

	// when
	comp, err := (&WebSocket{}).Instantiate(reg, params)

	// then
	assert.NoError(t, err)
	assert.Contains(t, comp.(*websocketImpl).url, "wss://example.com")
}

func TestWebSocket_Instantiate_SslFalse_GenerateWsUrl(t *testing.T) {
	// given
	reg := &mockRegistry{}
	params, err := nimble.ParseParams("ws://example.com?ssl=false")

	// when
	comp, err := (&WebSocket{}).Instantiate(reg, params)

	// then
	assert.NoError(t, err)
	assert.Contains(t, comp.(*websocketImpl).url, "ws://example.com")
}

func TestWebSocket_Instantiate_DefaultParamsValue(t *testing.T) {
	// given
	reg := &mockRegistry{}
	params, err := nimble.ParseParams("ws://test.com")
	assert.NoError(t, err)

	// when
	comp, err := (&WebSocket{}).Instantiate(reg, params)

	// then
	assert.NoError(t, err)
	ws := comp.(*websocketImpl)
	assert.Equal(t, true, ws.reconnect)
	assert.Equal(t, 5*time.Second, ws.reconnectDelay)
	assert.Equal(t, true, ws.lifecycleEvents)
	assert.Equal(t, 100, cap(ws.inboundChan))
	assert.Equal(t, 100, cap(ws.outputChan))
}

func TestWebSocket_Instantiate_OverrideAllDefaultParams(t *testing.T) {
	// given
	reg := &mockRegistry{}
	params, err := nimble.ParseParams("ws://custom.com?reconnect=false&reconnectDelay=2s&lifecycleEvents=false&inputBuffSize=10&outputBuffSize=20")
	assert.NoError(t, err)

	// when
	comp, err := (&WebSocket{}).Instantiate(reg, params)

	// then
	assert.NoError(t, err)
	ws := comp.(*websocketImpl)
	assert.Equal(t, false, ws.reconnect)
	assert.Equal(t, 2*time.Second, ws.reconnectDelay)
	assert.Equal(t, false, ws.lifecycleEvents)
	assert.Equal(t, 10, cap(ws.inboundChan))
	assert.Equal(t, 20, cap(ws.outputChan))
}

func TestWebSocket_Instantiate_UsuwaWartościZParamsValues(t *testing.T) {
	// given
	reg := &mockRegistry{}
	params, err := nimble.ParseParams("ws://custom.com?reconnect=false&reconnectDelay=2s&lifecycleEvents=false&inputBuffSize=10&outputBuffSize=20")
	assert.NoError(t, err)

	// when
	_, err = (&WebSocket{}).Instantiate(reg, params)

	// then
	assert.NoError(t, err)
	assert.Equal(t, params.Values.Encode(), "")
}
