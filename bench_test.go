package jstream

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

// chunkReader limits the number of bytes returned by each Read call,
// emulating a pipe or network source that delivers data in small chunks.
type chunkReader struct {
	r io.Reader
	n int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(p) > c.n {
		p = p[:c.n]
	}
	return c.r.Read(p)
}

// benchInput returns ~2.2MB of newline delimited JSON tool-call records.
func benchInput() []byte {
	var b strings.Builder
	b.Grow(2300 * 1024)
	for i := 0; i < 20000; i++ {
		fmt.Fprintf(&b, `{"type":"tool_use","id":"toolu_%05d","name":"read_file","input":{"path":"/src/pkg/file_%05d.go","offset":%d,"limit":2000}}`+"\n", i, i, i*10)
	}
	return []byte(b.String())
}

var benchData = benchInput()

// benchRecords is the number of values emitted at depth 1: each input
// record has two string values and two number values.
const benchRecords = 20000 * 4

func benchmarkDecode(b *testing.B, chunkSize int) {
	b.SetBytes(int64(len(benchData)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r := &chunkReader{r: bytes.NewReader(benchData), n: chunkSize}
		decoder := NewDecoder(r, 1)
		var n int
		for range decoder.Stream() {
			n++
		}
		if err := decoder.Err(); err != nil {
			b.Fatal(err)
		}
		if n != benchRecords {
			b.Fatalf("expected %d values, got %d", benchRecords, n)
		}
	}
}

func BenchmarkDecodeChunked(b *testing.B) {
	for _, size := range []int{1, 8, 64, 512, 4096, 65536} {
		b.Run(fmt.Sprintf("chunk=%d", size), func(b *testing.B) {
			benchmarkDecode(b, size)
		})
	}
}
