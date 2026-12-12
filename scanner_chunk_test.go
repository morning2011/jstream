package jstream

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// chunkInput builds newline-delimited JSON records of the shape that is
// common in tool-call payloads, exercising a mix of strings, numbers and
// nested objects at a fixed depth.
func chunkInput(n int) []byte {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, `{"type":"tool_use","id":"toolu_%06d","name":"read_file","input":{"path":"/src/pkg/file_%06d.go","offset":%d,"limit":2000}}`+"\n", i, i, i*10)
	}
	return []byte(b.String())
}

// collect decodes data through a reader that yields at most chunk bytes
// per Read and returns every emitted value.
func collect(t *testing.T, data []byte, chunk, depth int, kv bool) []*MetaValue {
	t.Helper()
	r := &chunkReader{r: bytes.NewReader(data), n: chunk}
	d := NewDecoder(r, depth)
	if kv {
		d = d.EmitKV()
	}
	var out []*MetaValue
	for mv := range d.Stream() {
		out = append(out, mv)
	}
	if err := d.Err(); err != nil {
		t.Fatalf("chunk=%d: %v", chunk, err)
	}
	return out
}

// TestChunkedEquivalence is the core regression test for the buffered
// scanner: the parser output must not depend on how the underlying reader
// chunks the input. Values, offsets, lengths and depths are compared
// against a single-read decode of the same document.
func TestChunkedEquivalence(t *testing.T) {
	cases := [][]byte{
		[]byte(`{"a":"hello","b":123,"c":-4.5e2,"d":true,"e":null,"f":[1,2,3],"g":{"x":"y"}}`),
		[]byte("[\n  \"x\", \"y\\n\", \"z\\\"q\", \"\\u00e9\", \"\\ud834\\udcb2\"\n]"),
		[]byte(`[{"id":1},{"id":2},{"id":3}]`),
		[]byte(`[1, 2.5, -3, 4e2, true, false, null, "s"]`),
		chunkInput(2000),
	}
	for ci, data := range cases {
		base := collect(t, data, len(data), 1, false)
		baseRec := collect(t, data, len(data), -1, false)
		baseKV := collect(t, data, len(data), 1, true)
		for _, chunk := range []int{1, 2, 3, 5, 7, 13, 64, 1024, 4096} {
			if got := collect(t, data, chunk, 1, false); !reflect.DeepEqual(got, base) {
				t.Fatalf("case %d chunk=%d depth=1: got %d values, want %d", ci, chunk, len(got), len(base))
			}
			if got := collect(t, data, chunk, -1, false); !reflect.DeepEqual(got, baseRec) {
				t.Fatalf("case %d chunk=%d recursive: output differs", ci, chunk)
			}
			if got := collect(t, data, chunk, 1, true); !reflect.DeepEqual(got, baseKV) {
				t.Fatalf("case %d chunk=%d kv: output differs", ci, chunk)
			}
		}
	}
}

// TestBoundedInputRetention verifies that the scanner retains a fixed
// amount of input regardless of document size: peak heap use must not
// scale with a ten-fold larger input.
func TestBoundedInputRetention(t *testing.T) {
	peak := func(n int) uint64 {
		data := chunkInput(n)
		r := &chunkReader{r: bytes.NewReader(data), n: 4096}
		d := NewDecoder(r, 1)
		var high uint64
		var count int
		for range d.Stream() {
			count++
			if count%20000 == 0 {
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapInuse > high {
					high = m.HeapInuse
				}
			}
		}
		if err := d.Err(); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		if m.HeapInuse > high {
			high = m.HeapInuse
		}
		return high
	}

	small := peak(20000)
	large := peak(200000)
	t.Logf("peak heap: 2.6MB input=%.0fKB, 26MB input=%.0fKB", float64(small)/1e3, float64(large)/1e3)
	if large > small*2+8<<20 {
		t.Fatalf("retained input scaled with document size: small=%d large=%d", small, large)
	}
}

// TestLargeStringAcrossRing decodes a single string value longer than the
// ring buffer, forcing the parser to span multiple refills in the middle
// of a token.
func TestLargeStringAcrossRing(t *testing.T) {
	long := strings.Repeat("ab", 100000) // 200KB, larger than the ring
	body := fmt.Sprintf(`{"v":"%s"}`, long)
	for _, chunk := range []int{1, 7, 4096, 65536, len(body)} {
		r := &chunkReader{r: bytes.NewReader([]byte(body)), n: chunk}
		d := NewDecoder(r, 1)
		var got []interface{}
		for mv := range d.Stream() {
			got = append(got, mv.Value)
		}
		if err := d.Err(); err != nil {
			t.Fatalf("chunk=%d: %v", chunk, err)
		}
		if len(got) != 1 || got[0] != long {
			t.Fatalf("chunk=%d: got %d values (want one %d-byte string)", chunk, len(got), len(long))
		}
	}
}

// TestEscapesAtEveryOffset places an escaped string at many byte offsets
// so it straddles ring refills at different alignments.
func TestEscapesAtEveryOffset(t *testing.T) {
	const want = "a\nbéc\"d"
	for pad := 0; pad < 200; pad++ {
		body := "[" + strings.Repeat("1,", pad) + `"a\nbéc\"d"]`
		for _, chunk := range []int{1, 3, 11, 4096} {
			r := &chunkReader{r: bytes.NewReader([]byte(body)), n: chunk}
			d := NewDecoder(r, 1)
			var last interface{}
			var n int
			for mv := range d.Stream() {
				last = mv.Value
				n++
			}
			if err := d.Err(); err != nil {
				t.Fatalf("pad=%d chunk=%d: %v", pad, chunk, err)
			}
			if n != pad+1 || last != want {
				t.Fatalf("pad=%d chunk=%d: got n=%d last=%q", pad, chunk, n, last)
			}
		}
	}
}

// slowReader delivers at most 64 bytes per Read and records how many
// bytes it has handed over, so a test can confirm that decoded values are
// delivered before the input is fully read.
type slowReader struct {
	r       *bytes.Reader
	deliver int64
	delay   time.Duration
}

func (s *slowReader) Read(p []byte) (int, error) {
	if len(p) > 64 {
		p = p[:64]
	}
	n, err := s.r.Read(p)
	atomic.AddInt64(&s.deliver, int64(n))
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	return n, err
}

// TestIncrementalDelivery verifies that values are emitted while the
// reader is still producing input, rather than buffering the whole
// document first.
func TestIncrementalDelivery(t *testing.T) {
	data := chunkInput(20000)
	sr := &slowReader{r: bytes.NewReader(data), delay: 5 * time.Microsecond}
	d := NewDecoder(sr, 1)
	var early int
	for range d.Stream() {
		if atomic.LoadInt64(&sr.deliver) < int64(len(data)) {
			early++
		}
	}
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
	t.Logf("values emitted before reader finished: %d", early)
	if early < benchRecords/2 {
		t.Fatalf("too few values delivered incrementally: %d", early)
	}
}
