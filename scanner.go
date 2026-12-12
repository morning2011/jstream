package jstream

import (
	"io"
	"runtime"
	"sync/atomic"
)

const (
	// bufSize is the fixed size of the input ring buffer. The decoder
	// never retains more than this many bytes of input, regardless of
	// how the underlying reader chunks its data.
	bufSize = 1 << 16 // 64K
	bufMask = bufSize - 1

	// bufReserve leaves a small amount of already-consumed data behind
	// the consumer position untouched so back() can always revisit the
	// previous byte, even after the producer wraps the ring.
	bufReserve = 2

	// spinCount bounds how long the consumer spins waiting for the
	// producer to publish more data before blocking. Short reads are
	// common on pipes, so spinning briefly avoids a scheduler round
	// trip (and a channel wakeup) for every tiny chunk.
	spinCount = 1 << 12

	// publishInterval is the number of consumed bytes after which the
	// consumer advertises its progress, letting a producer that filled
	// the ring recycle space while the parser is still working instead
	// of only at the next blocking wait. Large enough to keep the atomic
	// store off the per-byte hot path.
	publishInterval = 1 << 12

	maxUint  = ^uint(0)
	maxInt   = int64(maxUint >> 1)
	nullByte = byte(0)
)

// scanner provides buffered, position-aware access to an io.Reader.
//
// A single producer goroutine reads into a fixed-size ring buffer and
// publishes an absolute write index; the parser consumes bytes directly
// from the ring. This decouples read chunk sizes from parser progress:
// a reader that hands over a few bytes per Read no longer forces a
// synchronization round trip per chunk. The producer only signals the
// consumer when it is actually blocked, and the consumer only publishes
// its progress in bulk, so neither side pays for an atomic operation
// per byte.
type scanner struct {
	pos       int64 // absolute position in reader: count of consumed bytes
	end       int64 // total byte count once EOF is reached, else maxInt
	readerErr error // underlying reader error, if any

	buf [bufSize]byte

	// consumer-owned state (never written by the producer)
	wl   int64 // cached value of w
	rPub int64 // last consumed position published to the producer

	// shared state, published with atomics
	w            int64 // absolute count of bytes written by the producer
	rCons        int64 // absolute count of bytes consumed, published by consumer
	waiting      int32 // 1 while the consumer is blocked waiting for data
	spaceWaiting int32 // 1 while the producer is blocked waiting for space

	dataWake  chan struct{} // producer -> consumer: data may be available
	spaceWake chan struct{} // consumer -> producer: space may be available
}

func newScanner(r io.Reader) *scanner {
	sr := &scanner{
		end:       maxInt,
		dataWake:  make(chan struct{}, 1),
		spaceWake: make(chan struct{}, 1),
	}
	go sr.fill(r)
	return sr
}

// fill is the producer goroutine. It reads directly into the ring and
// publishes the resulting write index. It stops at EOF or on reader
// error, recording the total number of bytes seen.
func (s *scanner) fill(r io.Reader) {
	var rpos int64

	defer func() {
		// Publish the final byte count before waking the consumer so a
		// waiter observes end (and readerErr) consistently.
		atomic.StoreInt64(&s.end, rpos)
		if atomic.LoadInt32(&s.waiting) == 1 {
			s.wakeData()
		}
	}()

	for {
		rc := atomic.LoadInt64(&s.rCons)
		space := int64(bufSize-bufReserve) - (rpos - rc)
		if space <= 0 {
			// Ring is full: wait for the consumer to make progress.
			// Drain any stale token, re-check, then block if needed.
			select {
			case <-s.spaceWake:
			default:
			}
			rc = atomic.LoadInt64(&s.rCons)
			if int64(bufSize-bufReserve)-(rpos-rc) <= 0 {
				atomic.StoreInt32(&s.spaceWaiting, 1)
				rc = atomic.LoadInt64(&s.rCons)
				if int64(bufSize-bufReserve)-(rpos-rc) <= 0 {
					<-s.spaceWake
				}
				atomic.StoreInt32(&s.spaceWaiting, 0)
			}
			continue
		}

		start := rpos & bufMask
		n := int64(bufSize) - start
		if n > space {
			n = space
		}

		got, err := r.Read(s.buf[start : start+n])
		if got > 0 {
			rpos += int64(got)
			atomic.StoreInt64(&s.w, rpos)
			// Only pay for a channel send when the consumer is blocked;
			// otherwise it is parsing or spinning and will observe w.
			if atomic.LoadInt32(&s.waiting) == 1 {
				s.wakeData()
			}
		}
		if err != nil {
			if err != io.EOF {
				s.readerErr = err
			}
			return
		}
		if got == 0 {
			// No data and no error; yield and retry.
			runtime.Gosched()
		}
	}
}

func (s *scanner) wakeData() {
	select {
	case s.dataWake <- struct{}{}:
	default:
	}
}

// remaining returns the number of unread bytes. If EOF for the
// underlying reader has not yet been found, the maximum possible
// integer value is returned.
func (s *scanner) remaining() int64 {
	if atomic.LoadInt64(&s.end) == maxInt {
		return maxInt
	}
	return atomic.LoadInt64(&s.end) - s.pos
}

// available returns a contiguous slice of buffered input starting at the
// current read position, blocking until at least one byte is available.
// The returned slice is valid until the next call to next, back,
// available, or publishConsumed, and may be overwritten once the
// consumer advances past it. It returns nil only at EOF or on a reader
// error.
func (s *scanner) available() []byte {
	if s.pos >= s.wl {
		if !s.waitData() {
			return nil
		}
	}
	start := s.pos & bufMask
	n := s.wl - s.pos
	if rem := int64(bufSize) - start; n > rem {
		n = rem
	}
	return s.buf[start : start+n]
}

// advance moves the read position forward by n bytes that have already
// been examined through available(). The caller must not use the slice
// returned by available() afterwards: the producer may recycle those
// bytes once the position is published.
func (s *scanner) advance(n int) {
	s.pos += int64(n)
	if s.wl < s.pos {
		s.wl = s.pos
	}
	// Advertise progress periodically so a producer waiting on a full
	// ring can recycle space while the parser is still decoding, rather
	// than waiting for the consumer to reach an empty ring.
	if s.pos-s.rPub >= publishInterval {
		s.publishConsumed()
	}
}

// cur reads the byte at the current position without advancing.
func (s *scanner) cur() byte {
	if s.pos == 0 {
		return nullByte
	}
	return s.buf[(s.pos-1)&bufMask]
}

// next reads the next byte and advances the reader position. It blocks
// until a byte is available or EOF is reached, in which case it returns
// a null byte without advancing.
func (s *scanner) next() byte {
	if s.pos >= s.wl {
		if !s.waitData() {
			return nullByte
		}
	}
	c := s.buf[s.pos&bufMask]
	s.pos++
	return c
}

// waitData blocks until the byte at index pos is available, or reports
// false once EOF (or a reader error) makes further bytes impossible.
// It also publishes the consumer position so a full-ring producer can
// recycle space.
func (s *scanner) waitData() bool {
	for {
		if w := atomic.LoadInt64(&s.w); s.pos < w {
			s.wl = w
			return true
		}
		if atomic.LoadInt64(&s.end) <= s.pos {
			s.wl = atomic.LoadInt64(&s.w)
			return false
		}

		// Spin briefly with the consumer parked on another P, giving the
		// producer a chance to publish without a scheduler round trip.
		for i := 0; i < spinCount; i++ {
			if w := atomic.LoadInt64(&s.w); s.pos < w {
				s.wl = w
				return true
			}
			if atomic.LoadInt64(&s.end) <= s.pos {
				s.wl = atomic.LoadInt64(&s.w)
				return false
			}
			if i&31 == 31 {
				runtime.Gosched()
			}
		}

		// Publish consumed position before blocking, handing the
		// producer any space it may be waiting for.
		s.publishConsumed()

		// Announce intent to block, then re-check: the producer only
		// signals when it sees this flag, so checking again after the
		// store closes the race with a concurrent data publish.
		atomic.StoreInt32(&s.waiting, 1)
		if w := atomic.LoadInt64(&s.w); s.pos < w {
			atomic.StoreInt32(&s.waiting, 0)
			s.wl = w
			return true
		}
		if atomic.LoadInt64(&s.end) <= s.pos {
			atomic.StoreInt32(&s.waiting, 0)
			s.wl = atomic.LoadInt64(&s.w)
			return false
		}
		<-s.dataWake
		atomic.StoreInt32(&s.waiting, 0)
	}
}

// publishConsumed hands the consumer's current position to the producer
// so a blocked producer can recycle ring space. It is called only on the
// slow path (waiting for data), so the atomic store and wakeup never sit
// on the per-byte hot path.
func (s *scanner) publishConsumed() {
	if s.pos <= s.rPub {
		return
	}
	s.rPub = s.pos
	atomic.StoreInt64(&s.rCons, s.pos)
	if atomic.LoadInt32(&s.spaceWaiting) == 1 {
		select {
		case s.spaceWake <- struct{}{}:
		default:
		}
	}
}

// back undoes a previous call to next(), moving backward one byte.
// As only a one-byte lookback is guaranteed, any subsequent calls to
// back() before calling next() may panic.
func (s *scanner) back() {
	if s.pos == 0 {
		panic("back buffer exhausted")
	}
	s.pos--
}
