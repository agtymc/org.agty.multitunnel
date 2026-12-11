//go:build !linux

package diagnostics

import (
	"errors"
	"net"
)

func verifyPeerUID(*net.UnixConn, uint32) error {
	return errors.New("diagnostics socket peer verification requires Linux")
}
