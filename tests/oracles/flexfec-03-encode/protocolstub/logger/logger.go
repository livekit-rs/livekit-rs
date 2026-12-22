// Minimal stand-in for github.com/livekit/protocol/logger, sealed by SOURCE.json.
// Only the methods pkg/sfu/flexfec/decoder.go actually calls are declared.
package logger

type Logger interface {
	Debugw(msg string, keysAndValues ...any)
	Infow(msg string, keysAndValues ...any)
}

type Nop struct{}

func (Nop) Debugw(string, ...any) {}
func (Nop) Infow(string, ...any)  {}
