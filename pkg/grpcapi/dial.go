package grpcapi

import "google.golang.org/grpc"

// Conn is a connection to a component. Calls on it may start before it is
// established and survive a reconnect, as on a *grpc.ClientConn.
type Conn interface {
	grpc.ClientConnInterface
	Close() error
}

// Dialer connects to the component at an address. The components talk to
// each other only through one, so a simulation can put its own network
// between them (see test/sim).
type Dialer func(address string) (Conn, error)

// Dial returns a Dialer that connects over gRPC.
func Dial(opts ...grpc.DialOption) Dialer {
	return func(address string) (Conn, error) {
		conn, err := grpc.NewClient(address, opts...)
		if err != nil {
			return nil, err // not conn: a nil *ClientConn is a non-nil Conn
		}
		return conn, nil
	}
}
