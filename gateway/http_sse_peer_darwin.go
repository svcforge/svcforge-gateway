package gateway

import "golang.org/x/sys/unix"

const supportsSSEPeerWatch = true

func ssePeerGone(fd int) bool {
	info, err := unix.GetsockoptTCPConnectionInfo(fd, unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
	if err != nil {
		return false
	}
	// Values from Darwin's netinet/tcp_fsm.h. CLOSE_WAIT means the
	// peer's FIN arrived, even with unread TLS bytes still queued.
	const tcpClosed, tcpCloseWait = 0, 5
	return info.State == tcpClosed || info.State >= tcpCloseWait
}
