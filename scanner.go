package jstream

import (
	"io"
	"sync/atomic"
)

const (
	chunk    = 4095 // ~4k
	maxUint  = ^uint(0)
	maxInt   = int64(maxUint >> 1)
	nullByte = byte(0)
)

// fillResult is handed from the reader goroutine to the decoding goroutine
// for every underlying Read. When err is non-nil the reader has reached a
// terminal state (io.EOF or a reader error) and no data follows; otherwise n
// bytes were read into nbuf.
type fillResult struct {
	n   int64
	err error
}

// scanner is a byte-at-a-time buffered reader over an io.Reader.
//
// The reader goroutine performs reads into nbuf and hands each filled buffer
// to next() through fillReady. The decoding goroutine copies the bytes it
// needs into the fixed-size buf window and consumes them with next(). The
// channel handoff transfers ownership of nbuf, so the two goroutines never
// touch the same buffer concurrently.
type scanner struct {
	// pos is the number of bytes already delivered to the decoder. After a
	// successful next(), cur() is the byte at input offset pos-1.
	pos int64

	// end is the total number of bytes the reader produced once it reached
	// a terminal state; while the reader is still active it is maxInt.
	// Accessed atomically.
	end int64

	// buf is the decoding goroutine's window. The current chunk occupies
	// buf[1:ifill+1]; buf[0] holds the final byte of the previous chunk so
	// back() can move one byte backwards across a chunk boundary.
	buf   [chunk + 1]byte
	nbuf  [chunk]byte // read target of the reader goroutine
	ipos  int         // index of the current byte in buf
	ifill int         // number of valid bytes in buf[1:]

	fillReq   chan struct{}
	fillReady chan fillResult

	// readerErr is written by the reader goroutine before publishing the
	// terminal fillResult and read by the decoder only after receiving that
	// result, so the channel handoff synchronizes the access.
	readerErr error

	// eof is owned by the decoding goroutine and set once the terminal
	// fillResult has been consumed.
	eof bool
}

func newScanner(r io.Reader) *scanner {
	sr := &scanner{
		end:       maxInt,
		fillReq:   make(chan struct{}),
		fillReady: make(chan fillResult),
	}

	go func() {
		var rpos int64 // total bytes read into buffers

		for range sr.fillReq {
		read:
			n, err := r.Read(sr.nbuf[:])

			if n > 0 {
				rpos += int64(n)
				// Hand the filled buffer to the decoder. The send completes
				// only once next() has received it and copied the bytes out,
				// after which it requests the next fill.
				sr.fillReady <- fillResult{n: int64(n)}
				continue
			}

			switch err {
			case nil: // no data and no error: retry the same fill request
				goto read
			case io.EOF: // reader is exhausted
			default: // unexpected reader error
				sr.readerErr = err
			}

			atomic.StoreInt64(&sr.end, rpos)
			// Publish the terminal state as a result instead of closing the
			// channel: a zero-value receive from a closed channel is
			// indistinguishable from a zero-length fill and previously caused
			// stale buffers to be re-delivered at end of stream.
			sr.fillReady <- fillResult{err: err}
			return
		}
	}()

	sr.fillReq <- struct{}{} // initial fill request

	return sr
}

// remaining returns the number of undelivered bytes. If the underlying reader
// has not yet reported its terminal state the maximum possible value is
// returned.
func (s *scanner) remaining() int64 {
	if atomic.LoadInt64(&s.end) == maxInt {
		return maxInt
	}
	return atomic.LoadInt64(&s.end) - s.pos
}

// read byte at current position (without advancing)
func (s *scanner) cur() byte { return s.buf[s.ipos] }

// next reads and returns the next byte, making it the current byte. When the
// end of the input is reached it returns nullByte and leaves the scanner
// positioned on the last delivered byte; repeated calls keep returning
// nullByte.
func (s *scanner) next() byte {
	if s.eof {
		return nullByte
	}

	s.ipos++

	if s.ipos <= s.ifill { // current window still has bytes
		s.pos++
		return s.buf[s.ipos]
	}

	// Current window is exhausted; wait for the next filled buffer.
	res := <-s.fillReady
	if res.err != nil {
		s.eof = true
		// Undo the speculative index advance so cur()/pos still describe
		// the last delivered byte.
		s.ipos--
		return nullByte
	}

	n := int(res.n)

	// Keep the last byte of the previous window as the one-byte lookback
	// for back(). This must happen before buf is overwritten.
	if s.ifill > 0 {
		s.buf[0] = s.buf[s.ifill]
	}

	copy(s.buf[1:], s.nbuf[:n])
	s.ifill = n
	s.ipos = 1

	// Request the next fill so the reader can prepare the following buffer
	// while the decoder consumes this one. The copy above completes before
	// the request is sent, so nbuf is safe to reuse.
	s.fillReq <- struct{}{}

	s.pos++
	return s.buf[1]
}

// back undoes a previous call to next(), moving backward one byte in the
// internal buffer. Only a lookback of one byte is guaranteed; calling back()
// more than once before another next() may panic.
func (s *scanner) back() {
	if s.ipos <= 0 {
		panic("back buffer exhausted")
	}
	s.ipos--
	s.pos--
}
