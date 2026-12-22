module livekit-rs-tests/flexfec03encodeoracle

go 1.24.0

require (
	github.com/livekit/protocol v0.0.0-00010101000000-000000000000
	github.com/pion/interceptor v0.1.51
	github.com/pion/rtp v1.10.6
	go.uber.org/atomic v1.12.0
	go.uber.org/zap v1.28.0
)

require (
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/rtcp v1.2.20 // indirect
	go.uber.org/multierr v1.10.0 // indirect
)

replace github.com/livekit/protocol => ./protocolstub
