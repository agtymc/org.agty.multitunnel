package diagnostics

import (
	"fmt"
	"net"
	"syscall"
)

func verifyPeerUID(conn *net.UnixConn, expected uint32) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var cred *syscall.Ucred
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		cred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return err
	}
	if sockErr != nil {
		return fmt.Errorf("read diagnostics peer credentials: %w", sockErr)
	}
	if cred.Uid != expected {
		return fmt.Errorf("diagnostics socket belongs to UID %d, expected %d", cred.Uid, expected)
	}
	return nil
}
