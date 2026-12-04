package gateway

import (
	"bufio"
	"errors"
	"slices"
	"time"

	"github.com/valyala/fasthttp"
)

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
	} else if n := len(s.idle); n > 0 && s.open >= s.maxConns {
		// Make room for a fresh connection by closing an idle one.
		sc := s.idle[0]
		s.idle = slices.Delete(s.idle, 0, 1)
		s.mu.Unlock()
		_ = sc.conn.Close()
		return s.dialSlot(deadline)
	}
	if s.open < s.maxConns {
		s.open++
		s.mu.Unlock()
		return s.dialSlot(deadline)
	}
	wait := make(chan *streamConn, 1)
	s.waiters = append(s.waiters, wait)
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
		return s.handedOver(sc, fresh, deadline)
	case <-timer.C:
	case <-s.done:
		timeoutErr = errStreamClientClosed
	}
	s.mu.Lock()
	if i := slices.Index(s.waiters, wait); i >= 0 {
		s.waiters = slices.Delete(s.waiters, i, i+1)
		s.mu.Unlock()
		return nil, timeoutErr
	}
	s.mu.Unlock()
	// Handed a connection just as the wait ended: give it back.
	if sc := <-wait; sc != nil {
		s.release(sc, true)
	} else {
		s.freeSlot()
	}
	return nil, timeoutErr
}

// handedOver takes what release handed a waiter: a connection to reuse, or
// nil for the slot of a closed one.
func (s *streamClient) handedOver(sc *streamConn, fresh bool, deadline time.Time) (*streamConn, error) {
	if sc == nil {
		return s.dialSlot(deadline)
	}
	if fresh {
		_ = sc.conn.Close()
		return s.dialSlot(deadline)
	}
	return sc, nil
}

// dialSlot dials a connection for a slot the caller already counted in open.
func (s *streamClient) dialSlot(deadline time.Time) (*streamConn, error) {
	conn, err := s.dial(deadline)
	if err != nil {
		s.freeSlot()
		return nil, err
	}
	return &streamConn{
		conn: conn,
		br:   bufio.NewReaderSize(conn, streamBufferSize),
		bw:   bufio.NewWriterSize(conn, streamBufferSize),
	}, nil
}

// freeSlot gives an unused slot to the oldest waiter, or frees it.
func (s *streamClient) freeSlot() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if w := s.popWaiterLocked(); w != nil {
		w <- nil
		return
	}
	s.open--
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
	s.waiters[0] = nil
	s.waiters = s.waiters[1:]
	return w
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
	if w := s.popWaiterLocked(); w != nil {
		s.mu.Unlock()
		w <- sc
		return
	}
	if s.shut {
		s.open--
		s.mu.Unlock()
		_ = sc.conn.Close()
		return
	}
	s.idle = append(s.idle, sc)
	stale := s.reapLocked()
	s.mu.Unlock()
	closeConns(stale)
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
	close(s.done)
	s.mu.Unlock()
	closeConns(idle)
}
