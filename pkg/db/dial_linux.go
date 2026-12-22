package db

import (
	"syscall"
	"time"
)

// tcpUserTimeout is TCP_USER_TIMEOUT, which package syscall doesn't define.
const tcpUserTimeout = 0x12

// limitUnacked closes the connection once data has gone unacknowledged for d.
func limitUnacked(c syscall.RawConn, d time.Duration) error {
	var err error
	if ctlErr := c.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(d.Milliseconds()))
	}); ctlErr != nil {
		return ctlErr
	}
	return err
}
