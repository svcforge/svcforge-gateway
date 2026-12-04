package gateway

import (
	"bufio"
	"errors"
	"slices"
	"time"

	"github.com/valyala/fasthttp"
)

type streamWaiter struct {
	ready    chan *streamConn
	expandAt int64 // monotonic; zero when soft sizing is disabled
	growWait time.Duration
}

var errStreamClientClosed = errors.New("http stream client closed")

// acquire returns an idle connection, unless fresh, or dials a new one while
// fewer than maxConns are open. Otherwise it waits, in arrival order, for a
// connection to be released, until deadline (then ErrTimeout) or
// pooledConnWaitTimeout (then ErrNoFreeConns).
func (s *streamClient) acquire(deadline time.Time, fresh bool) (*streamConn, error) {
	s.mu.Lock()
	if s.shut {
		s.mu.Unlock()
		return nil, errStreamClientClosed
	}
	stale := s.reapLocked()
	defer closeConns(stale)
	if !fresh {
		if sc := s.popIdleLocked(); sc != nil {
			s.mu.Unlock()
			return sc, nil
		}
	}
	var replaced *streamConn
	if fresh && s.open >= s.dialLimitLocked() && len(s.idle) > 0 && s.dialing < upstreamMaxConcurrentDials {
		// Make room for an explicitly fresh socket if an idle one is
		// occupying the last pool slot.
		replaced = s.idle[0]
		s.idle = slices.Delete(s.idle, 0, 1)
		s.open--
	}
	if s.reserveDialLocked() {
		s.mu.Unlock()
		if replaced != nil {
			_ = replaced.conn.Close()
		}
		return s.dialSlot(deadline)
	}
	wait := make(chan *streamConn, 1)
	w := streamWaiter{ready: wait}
	if s.growAfter > 0 {
		delay := s.growAfter
		if !deadline.IsZero() {
			delay = max(0, min(delay, time.Until(deadline)/3))
		}
		w.expandAt = monoNow() + int64(delay)
		w.growWait = delay
	}
	s.waiters = append(s.waiters, w)
	s.armGrowthLocked()
	s.mu.Unlock()

	limit, timeoutErr := pooledConnWaitTimeout, fasthttp.ErrNoFreeConns
	if !deadline.IsZero() {
		if until := time.Until(deadline); until < limit {
			limit, timeoutErr = until, fasthttp.ErrTimeout
		}
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case sc := <-wait:
		if sc == nil {
			return s.dialSlot(deadline)
		}
		// This connection has just answered a request. Even a stale-socket
		// retry can use it: unlike the idle stack it did not sit unused.
		return sc, nil
	case <-timer.C:
	case <-s.done:
		timeoutErr = errStreamClientClosed
	}
	s.mu.Lock()
	if i := slices.IndexFunc(s.waiters, func(w streamWaiter) bool { return w.ready == wait }); i >= 0 {
		s.waiters = slices.Delete(s.waiters, i, i+1)
		s.mu.Unlock()
		return nil, timeoutErr
	}
	s.mu.Unlock()
	// Handed a connection just as the wait ended: give it back.
	if sc := <-wait; sc != nil {
		s.release(sc, true)
	} else {
		s.finishDial(false)
	}
	return nil, timeoutErr
}

// dialSlot dials a connection for a slot the caller already counted in open.
func (s *streamClient) dialSlot(deadline time.Time) (*streamConn, error) {
	conn, err := s.dial(deadline)
	s.finishDial(err == nil)
	if err != nil {
		return nil, err
	}
	return &streamConn{
		conn: conn,
		br:   bufio.NewReaderSize(conn, streamBufferSize),
		bw:   bufio.NewWriterSize(conn, streamBufferSize),
	}, nil
}

// Bound pending dials inside each pool too. Requests not yet committed
// to dialing can take an idle connection as soon as another request ends.
func (s *streamClient) reserveDialLocked() bool {
	if s.shut || s.open >= s.dialLimitLocked() || s.dialing >= upstreamMaxConcurrentDials {
		return false
	}
	s.open++
	s.dialing++
	return true
}

func (s *streamClient) startWaitingDialLocked() {
	for len(s.waiters) > 0 && s.reserveDialLocked() {
		s.popWaiterLocked() <- nil
	}
	s.armGrowthLocked()
}

func (s *streamClient) dialLimitLocked() int {
	if s.softConns > 0 {
		return min(s.softConns, s.maxConns)
	}
	return s.maxConns
}

// One timer per pool, only while the soft limit is actually keeping
// waiters from dialing. Fast requests normally reuse a released socket
// before the timer fires. Slow or streaming requests can grow the pool.
func (s *streamClient) armGrowthLocked() {
	if s.growTimer != nil || s.shut || len(s.waiters) == 0 || s.softConns <= 0 ||
		s.softConns >= s.maxConns || s.open < s.softConns {
		return
	}
	// Don't grow on an old queue from the initial dial wave. Give the
	// connections in this window a full chance to return before growing.
	s.growTimer = time.AfterFunc(s.waiters[0].growWait, s.growIfQueued)
}

func (s *streamClient) growIfQueued() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.growTimer = nil
	if s.shut || len(s.waiters) == 0 || s.open < s.softConns || s.softConns >= s.maxConns {
		return
	}
	if monoNow() >= s.waiters[0].expandAt {
		s.softConns = min(2*s.softConns, s.maxConns)
		s.startWaitingDialLocked()
		return
	}
	s.armGrowthLocked()
}

func (s *streamClient) finishDial(opened bool) {
	s.mu.Lock()
	s.dialing--
	if !opened {
		s.open--
	}
	s.startWaitingDialLocked()
	s.mu.Unlock()
}

// freeSlot releases a live connection's pool slot.
func (s *streamClient) freeSlot() {
	s.mu.Lock()
	s.open--
	s.startWaitingDialLocked()
	s.mu.Unlock()
}

// popIdleLocked returns the most recently used idle connection. Call
// reapLocked first, so it is not stale.
func (s *streamClient) popIdleLocked() *streamConn {
	last := len(s.idle) - 1
	if last < 0 {
		return nil
	}
	sc := s.idle[last]
	s.idle[last] = nil
	s.idle = s.idle[:last]
	return sc
}

// reapLocked removes connections idle for longer than maxIdleAge, which
// the upstream may be about to close, and returns them for the caller to
// close after unlocking. The idle list is in release order, so they are at
// its start.
func (s *streamClient) reapLocked() []*streamConn {
	now := monoNow()
	n := 0
	for n < len(s.idle) && now-s.idle[n].idleSince >= int64(s.maxIdleAge) {
		n++
	}
	if n == 0 {
		return nil
	}
	stale := slices.Clone(s.idle[:n])
	s.idle = slices.Delete(s.idle, 0, n)
	s.open -= n
	if s.initialConns > 0 && s.open <= s.initialConns && len(s.waiters) == 0 {
		s.softConns = s.initialConns
	}
	return stale
}

func closeConns(conns []*streamConn) {
	for _, sc := range conns {
		_ = sc.conn.Close()
	}
}

func (s *streamClient) popWaiterLocked() chan *streamConn {
	if len(s.waiters) == 0 {
		return nil
	}
	w := s.waiters[0]
	s.waiters[0] = streamWaiter{}
	s.waiters = s.waiters[1:]
	return w.ready
}

// release hands sc to the oldest waiter or keeps it idle when reuse, and
// closes it otherwise, handing its slot to a waiter.
func (s *streamClient) release(sc *streamConn, reuse bool) {
	if !reuse {
		_ = sc.conn.Close()
		s.freeSlot()
		return
	}
	sc.idleSince = monoNow()
	sc.reused = true
	s.mu.Lock()
	if s.shut {
		s.open--
		s.mu.Unlock()
		_ = sc.conn.Close()
		return
	}
	if w := s.popWaiterLocked(); w != nil {
		s.mu.Unlock()
		w <- sc
		return
	}
	s.idle = append(s.idle, sc)
	s.mu.Unlock()
}

// Close closes idle connections and fails waiting and later requests;
// connections in use close when released.
func (s *streamClient) Close() {
	s.mu.Lock()
	if s.shut {
		s.mu.Unlock()
		return
	}
	idle := s.idle
	s.idle = nil
	s.open -= len(idle)
	s.shut = true
	if s.growTimer != nil {
		s.growTimer.Stop()
		s.growTimer = nil
	}
	close(s.done)
	s.mu.Unlock()
	closeConns(idle)
}
