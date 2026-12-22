//go:build !linux

package db

import (
	"syscall"
	"time"
)

// limitUnacked does nothing: only Linux, where Conductor runs in production,
// lets a socket limit this.
func limitUnacked(syscall.RawConn, time.Duration) error { return nil }
