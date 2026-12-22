package db

import (
	"context"
	"net"
	"strings"
	"syscall"
	"time"

	"github.com/lib/pq"
)

// peerTimeout is how long a connection to Postgres may get no sign of life
// from the other side. lib/pq keeps waiting for an answer after a query's
// context has ended, so without this a query on a connection whose peer
// vanished hangs until TCP gives up, about 15 minutes.
const peerTimeout = 10 * time.Second

// dialer opens connections to Postgres that notice when the peer is gone.
type dialer struct{}

func (dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d := net.Dialer{
		// For a peer that vanishes while a query runs. It answers these
		// probes however long the query takes.
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: peerTimeout / 2, Interval: peerTimeout / 5, Count: 3},
	}
	if strings.HasPrefix(network, "tcp") {
		// For one that is already gone when a query is sent.
		d.Control = func(_, _ string, c syscall.RawConn) error { return limitUnacked(c, peerTimeout) }
	}
	return d.DialContext(ctx, network, address)
}

func (d dialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

func (d dialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

// NewListener returns a listener for notifications that reconnects when its
// connection is lost.
func NewListener(dsn string, callback pq.EventCallbackType) *pq.Listener {
	return pq.NewDialListener(dialer{}, dsn, time.Second, 10*time.Second, callback)
}
