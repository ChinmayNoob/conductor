package db

import (
	"context"
	"log/slog"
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

// The channels Postgres notifies when something is stored that a leader has to
// act on.
const (
	ChannelTasks     = "conductor_tasks"
	ChannelSchedules = "conductor_schedules"
	ChannelWebhooks  = "conductor_webhooks"
)

// Listen calls notified with the channel of each notification until ctx ends.
// It reconnects when its connection is lost, and then calls notified with ""
// because any notification may have been missed meanwhile.
func Listen(ctx context.Context, dsn string, notified func(channel string)) error {
	l := pq.NewDialListener(dialer{}, dsn, time.Second, 10*time.Second, func(ev pq.ListenerEventType, err error) {
		if err != nil {
			slog.Warn("Notification listener", "event", ev, "error", err)
		}
	})
	defer l.Close()
	for _, ch := range []string{ChannelTasks, ChannelSchedules, ChannelWebhooks} {
		if err := l.Listen(ch); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case n := <-l.Notify:
			if n == nil { // reconnected
				notified("")
			} else {
				notified(n.Channel)
			}
		}
	}
}
