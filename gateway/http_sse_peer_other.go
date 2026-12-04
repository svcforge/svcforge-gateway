//go:build !linux && !darwin

package gateway

// Other platforms still release the stream on write failure or idle timeout.
const supportsSSEPeerWatch = false

func ssePeerGone(int) bool { return false }
