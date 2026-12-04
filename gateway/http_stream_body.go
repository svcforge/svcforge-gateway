package gateway

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http/httputil"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

// streamBody is a response body read from an upstream connection while it
// is written to the client. Each read from the upstream, and each write to
// the client, must make progress within the stream client's idle timeout,
// so neither a stalled upstream nor a client that stopped reading holds the
// upstream connection forever. Close returns the connection to the pool
// when the body was read to its end, and closes it otherwise.
type streamBody struct {
	client      *streamClient
	sc          *streamConn
	pipe        *pipeConn // an SSE stream still occupying its pipeline slot
	idleTimeout time.Duration
	// clientConn is the client connection the body is written to; nil
	// until the body is handed to the client.
	clientConn net.Conn
	peerWatch  *ssePeerWatch
	// readUntil, when set, bounds upstream reads instead of the idle
	// timeout from now, if earlier.
	readUntil time.Time
	// remaining is the number of body bytes left for a Content-Length
	// body; -1 for chunked, -2 for a body that ends when the upstream
	// closes the connection.
	remaining int
	chunked   io.Reader
	prefix    []byte
	keepAlive bool
	done      bool
	closed    bool
}

func newStreamBody(client *streamClient, sc *streamConn, length int, connClose bool) *streamBody {
	b := &streamBody{client: client, sc: sc, remaining: length, keepAlive: !connClose && length != -2}
	if client != nil {
		b.idleTimeout = client.idleTimeout
	}
	if length == -1 {
		b.chunked = httputil.NewChunkedReader(sc.br)
	}
	return b
}

func newPipelineStreamBody(pc *pipeConn, br *bufio.Reader, length int) *streamBody {
	body := newStreamBody(nil, &streamConn{conn: pc.conn, br: br}, length, true)
	body.pipe = pc
	body.idleTimeout = streamIdleTimeout
	return body
}

var errUpstreamBodyCut = errors.New("http upstream body ended early")

func (b *streamBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	if b.done {
		return 0, io.EOF
	}
	if b.remaining >= 0 && len(p) > b.remaining {
		p = p[:b.remaining]
	}
	now := time.Now()
	readDeadline := now.Add(b.idleTimeout)
	if !b.readUntil.IsZero() && b.readUntil.Before(readDeadline) {
		readDeadline = b.readUntil
	}
	_ = b.sc.conn.SetReadDeadline(readDeadline)
	if b.clientConn != nil {
		// fasthttp writes what Read returned before reading again.
		_ = b.clientConn.SetWriteDeadline(now.Add(b.idleTimeout))
	}
	var n int
	var err error
	switch {
	case b.remaining == -1:
		n, err = b.chunked.Read(p)
		if err == io.EOF {
			err = b.readTrailer()
		}
	case b.remaining == -2:
		// Only a clean close ends the body; a reset may have cut it.
		n, err = b.sc.br.Read(p)
		if err == io.EOF {
			b.done = true
			return n, io.EOF
		}
	default:
		n, err = b.sc.br.Read(p)
		b.remaining -= n
		if b.remaining == 0 {
			b.done = true
			if err == nil || err == io.EOF {
				return n, io.EOF
			}
		} else if err == io.EOF {
			err = errUpstreamBodyCut
		}
	}
	return n, err
}

// readTrailer consumes the trailer after the last chunk; trailers are not
// forwarded. The connection closing before the trailer ends is an error:
// the body is complete, but the connection must not be reused.
func (b *streamBody) readTrailer() error {
	var trailer fasthttp.ResponseHeader
	if err := trailer.ReadTrailer(b.sc.br); err != nil {
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	b.done = true
	return io.EOF
}

// streamCopyBufs holds the buffers WriteTo copies through, so a streamed
// body costs no per-response allocation.
var streamCopyBufs = sync.Pool{New: func() any {
	buf := make([]byte, 64<<10)
	return &buf
}}

// WriteTo copies the body to w through a large pooled buffer. fasthttp
// would otherwise copy through its 4 KiB buffer, setting a read deadline
// for every 4 KiB.
func (b *streamBody) WriteTo(w io.Writer) (int64, error) {
	buf := streamCopyBufs.Get().(*[]byte)
	defer streamCopyBufs.Put(buf)
	bw, _ := w.(*bufio.Writer)
	var total int64
	for {
		n, err := b.Read(*buf)
		if n > 0 {
			written, werr := w.Write((*buf)[:n])
			total += int64(written)
			if werr != nil {
				return total, werr
			}
			// fasthttp flushes chunked responses itself. For a fixed-length
			// stream it uses WriteTo with a buffered writer; send any pending
			// bytes before the next upstream read can block.
			if bw != nil && bw.Buffered() > 0 {
				if err := bw.Flush(); err != nil {
					return total, err
				}
			}
		}
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
}

// readPrefix reads up to limit bytes of a body of unknown length, before
// deadline when set. done reports that the body ended within them;
// otherwise Read returns them before the rest of the body.
func (b *streamBody) readPrefix(limit int, deadline time.Time) (prefix []byte, done bool, err error) {
	b.readUntil = deadline
	defer func() { b.readUntil = time.Time{} }()
	buf := make([]byte, 0, 32<<10)
	for len(buf) <= limit {
		if len(buf) == cap(buf) {
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := b.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, true, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	b.prefix = buf
	return buf, false, nil
}

// readAll reads the rest of the body into resp, setting its Content-Length.
func (b *streamBody) readAll(resp *fasthttp.Response) error {
	body := resp.SwapBody(nil)[:0]
	_, err := b.WriteTo((*bytesWriter)(&body))
	resp.SwapBody(body)
	resp.Header.SetContentLength(len(body))
	return err
}

type bytesWriter []byte

func (w *bytesWriter) Write(p []byte) (int, error) {
	*w = append(*w, p...)
	return len(p), nil
}

// Close releases the upstream connection: back to the pool when the body
// was read to its end, closed otherwise (for example when the client went
// away mid-body).
func (b *streamBody) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	peerPresent := b.peerWatch.stoppedCleanly()
	if b.clientConn != nil {
		// Later responses on the client connection set their own.
		_ = b.clientConn.SetWriteDeadline(time.Time{})
	}
	if b.pipe != nil {
		b.pipe.fail(errPipelineClosed)
		return nil
	}
	b.client.release(b.sc, b.done && b.keepAlive && peerPresent)
	return nil
}
