package tunnel

import (
	"context"
	"fmt"
	"net"
	"time"
)

// WithDeadline gives one handshake or exchange exclusive use of the connection
// until it completes or ctx expires. The caller closes the connection on error.
func WithDeadline(ctx context.Context, conn net.Conn, exchange func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		close(interrupted)
	})
	err := exchange()
	if !stop() {
		<-interrupted
	}
	if cause := ctx.Err(); cause != nil {
		if err != nil {
			return fmt.Errorf("%w: %w", cause, err)
		}
		return cause
	}
	if err != nil {
		return err
	}
	return conn.SetDeadline(time.Time{})
}
