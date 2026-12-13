//go:build !darwin

package tunnel

import (
	"context"

	"github.com/quic-go/quic-go"
)

func dialQUIC(ctx context.Context, cfg ClientConfig) (*quic.Conn, error) {
	return quic.DialAddr(ctx, cfg.ServerAddr, cfg.tlsConfig(), cfg.quicConfig())
}
