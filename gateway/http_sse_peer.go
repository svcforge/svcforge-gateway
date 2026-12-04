package gateway

import (
	"net"
	"syscall"
	"time"
)

const ssePeerCheckInterval = 100 * time.Millisecond

// tcpTransport unwraps TLS without reading or writing protocol bytes.
func tcpTransport(conn net.Conn) net.Conn {
	if wrapper, ok := conn.(interface{ NetConn() net.Conn }); ok {
		return wrapper.NetConn()
	}
	return conn
}

type ssePeerWatch struct {
	stop chan struct{}
	done chan struct{}
	lost bool // read only after done closes
}

// Watch the socket without consuming request bytes or injecting SSE frames.
// An SSE peer that sends FIN is treated as having left the subscription.
// fasthttp's request context does not report per-client disconnects.
func watchSSEPeer(downstream, upstream net.Conn) *ssePeerWatch {
	if !supportsSSEPeerWatch {
		return nil
	}
	tcp, ok := tcpTransport(downstream).(*net.TCPConn)
	if !ok {
		return nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil
	}
	w := &ssePeerWatch{stop: make(chan struct{}), done: make(chan struct{})}
	go w.run(raw, upstream)
	return w
}

func (w *ssePeerWatch) run(raw syscall.RawConn, upstream net.Conn) {
	defer close(w.done)
	ticker := time.NewTicker(ssePeerCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-ticker.C:
			gone := false
			if err := raw.Control(func(fd uintptr) { gone = ssePeerGone(int(fd)) }); err != nil || gone {
				w.lost = true
				// Closing the underlying TCP socket interrupts a pending
				// upstream read even if TLS is in use. Do not wait to send
				// a TLS close_notify to an idle upstream.
				_ = tcpTransport(upstream).Close()
				return
			}
		}
	}
}

// Join the watcher before allowing the upstream socket to be reused.
func (w *ssePeerWatch) stoppedCleanly() bool {
	if w == nil {
		return true
	}
	close(w.stop)
	<-w.done
	return !w.lost
}
