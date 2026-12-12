// Package tailregress contains black-box regression tests for the stream-tail
// delivery fix. It lives in a separate package so its helper and test names
// cannot collide with tests added to the jstream package itself.
package tailregress_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/bcicen/jstream"
)

// splitReader delivers data in fixed-size chunks, optionally yielding and/or
// sleeping between reads to widen scheduling windows.
type splitReader struct {
	data  []byte
	pos   int
	size  int
	delay time.Duration
	yield bool
}

func (r *splitReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	if r.yield {
		runtime.Gosched()
	}
	n := r.size
	if n > len(p) {
		n = len(p)
	}
	if rem := len(r.data) - r.pos; n > rem {
		n = rem
	}
	copy(p, r.data[r.pos:r.pos+n])
	r.pos += n
	return n, nil
}

// scheduleReader returns chunks according to an explicit list of sizes.
type scheduleReader struct {
	data  []byte
	pos   int
	sizes []int
	call  int
	delay time.Duration
}

func (r *scheduleReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	var n int
	if r.call < len(r.sizes) {
		n = r.sizes[r.call]
		r.call++
	}
	if n <= 0 || n > len(p) {
		n = len(p)
	}
	if rem := len(r.data) - r.pos; n > rem {
		n = rem
	}
	copy(p, r.data[r.pos:r.pos+n])
	r.pos += n
	return n, nil
}

// failReader serves up to failAfter bytes of fill byte and then returns a
// deliberate reader error.
type failReader struct {
	data      []byte
	pos       int
	failAfter int
}

var errInjected = errors.New("intentionally unexpected reader error")

func (r *failReader) Read(p []byte) (int, error) {
	if r.pos >= r.failAfter {
		return 0, errInjected
	}
	n := len(p)
	if remain := r.failAfter - r.pos; n > remain {
		n = remain
	}
	if avail := len(r.data) - r.pos; n > avail {
		n = avail
	}
	copy(p, r.data[r.pos:r.pos+n])
	r.pos += n
	if r.pos >= r.failAfter {
		return n, errInjected
	}
	return n, nil
}

type wantRec struct {
	token string
	value interface{}
	vt    jstream.ValueType
}

func runStream(t *testing.T, r io.Reader, depth int, opts ...func(*jstream.Decoder)) ([]jstream.MetaValue, error) {
	t.Helper()
	d := jstream.NewDecoder(r, depth)
	for _, opt := range opts {
		opt(d)
	}
	var mvs []jstream.MetaValue
	for mv := range d.Stream() {
		mvs = append(mvs, *mv)
	}
	return mvs, d.Err()
}

func checkRecords(t *testing.T, input string, want []wantRec, mvs []jstream.MetaValue, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected decoder error: %v", err)
	}
	if len(mvs) != len(want) {
		t.Fatalf("record count = %d, want %d; mvs=%+v", len(mvs), len(want), mvs)
	}
	search := 0
	for i, w := range want {
		mv := mvs[i]
		off := bytes.Index([]byte(input[search:]), []byte(w.token))
		if off < 0 {
			t.Fatalf("record %d: token %q not found in remaining input %q", i, w.token, input[search:])
		}
		off += search
		search = off + len(w.token)

		if mv.Offset != off {
			t.Errorf("record %d (%s): Offset=%d want %d", i, w.token, mv.Offset, off)
		}
		if mv.Length != len(w.token) {
			t.Errorf("record %d (%s): Length=%d want %d", i, w.token, mv.Length, len(w.token))
		}
		if got := input[mv.Offset : mv.Offset+mv.Length]; got != w.token {
			t.Errorf("record %d: source span %q != token %q", i, got, w.token)
		}
		if mv.ValueType != w.vt {
			t.Errorf("record %d (%s): ValueType=%v want %v", i, w.token, mv.ValueType, w.vt)
		}
		if !reflect.DeepEqual(mv.Value, w.value) {
			t.Errorf("record %d (%s): Value=%#v (%T) want %#v (%T)", i, w.token, mv.Value, mv.Value, w.value, w.value)
		}
	}
}

var tailStreams = []struct {
	name  string
	input string
	want  []wantRec
}{
	{
		name:  "single integer EOF",
		input: `123`,
		want:  []wantRec{{`123`, float64(123), jstream.Number}},
	},
	{
		name:  "single digit EOF",
		input: `7`,
		want:  []wantRec{{`7`, float64(7), jstream.Number}},
	},
	{
		name:  "integer lines last no newline",
		input: "1\n2\n3",
		want: []wantRec{
			{`1`, float64(1), jstream.Number},
			{`2`, float64(2), jstream.Number},
			{`3`, float64(3), jstream.Number},
		},
	},
	{
		name:  "integer lines multi-digit last",
		input: "1\n2\n345",
		want: []wantRec{
			{`1`, float64(1), jstream.Number},
			{`2`, float64(2), jstream.Number},
			{`345`, float64(345), jstream.Number},
		},
	},
	{
		name:  "mixed numeric forms at tail",
		input: "1\n2.5\n-7\n99\n1.25e-3\n3E+2",
		want: []wantRec{
			{`1`, float64(1), jstream.Number},
			{`2.5`, 2.5, jstream.Number},
			{`-7`, float64(-7), jstream.Number},
			{`99`, float64(99), jstream.Number},
			{`1.25e-3`, 0.00125, jstream.Number},
			{`3E+2`, 300.0, jstream.Number},
		},
	},
	{
		name:  "floats and negatives single stream",
		input: `-0.5 -100 0 0.0001`,
		want: []wantRec{
			{`-0.5`, -0.5, jstream.Number},
			{`-100`, float64(-100), jstream.Number},
			{`0`, float64(0), jstream.Number},
			{`0.0001`, 0.0001, jstream.Number},
		},
	},
	{
		name: "mixed record types ending number",
		input: `{"a":1}
[1,2,"x"]
true
null
"hello"
42`,
		want: []wantRec{
			{`{"a":1}`, map[string]interface{}{"a": float64(1)}, jstream.Object},
			{`[1,2,"x"]`, []interface{}{float64(1), float64(2), "x"}, jstream.Array},
			{`true`, true, jstream.Boolean},
			{`null`, nil, jstream.Null},
			{`"hello"`, "hello", jstream.String},
			{`42`, float64(42), jstream.Number},
		},
	},
	{
		name: "jsonlines objects last numeric field",
		input: `{"id":1,"v":10}
{"id":2,"v":20}
{"id":3,"v":300}`,
		want: []wantRec{
			{`{"id":1,"v":10}`, map[string]interface{}{"id": float64(1), "v": float64(10)}, jstream.Object},
			{`{"id":2,"v":20}`, map[string]interface{}{"id": float64(2), "v": float64(20)}, jstream.Object},
			{`{"id":3,"v":300}`, map[string]interface{}{"id": float64(3), "v": float64(300)}, jstream.Object},
		},
	},
	{
		name:  "number exactly at buffer boundary",
		input: string(bytes.Repeat([]byte("9"), 4095)),
		want:  []wantRec{{string(bytes.Repeat([]byte("9"), 4095)), math.Inf(1), jstream.Number}},
	},
	{
		name:  "long stream crossing buffers ending number",
		input: fmt.Sprintf("%s\n%d", string(bytes.Repeat([]byte(" "), 4095*2+7)), 987654321),
		want:  []wantRec{{`987654321`, float64(987654321), jstream.Number}},
	},
}

func TestTailDeliveryChunkSizes(t *testing.T) {
	sizes := []int{1, 2, 3, 7, 8, 15, 16, 31, 63, 64, 127, 255, 1024, 4094, 4095, 4096, 4097, 8191, 8192, 8193, 1 << 16}
	for _, tc := range tailStreams {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			reference, err := runStream(t, bytes.NewReader([]byte(tc.input)), 0)
			if err != nil {
				t.Fatalf("reference decode failed: %v", err)
			}
			checkRecords(t, tc.input, tc.want, reference, nil)

			for _, size := range sizes {
				if size > len(tc.input) && size != 1<<16 {
					continue
				}
				for iter := 0; iter < 5; iter++ {
					mvs, derr := runStream(t, &splitReader{data: []byte(tc.input), size: size}, 0)
					checkRecords(t, tc.input, tc.want, mvs, derr)
					if len(mvs) != len(reference) {
						t.Fatalf("chunk=%d iter=%d count mismatch", size, iter)
					}
					for i := range reference {
						if !reflect.DeepEqual(mvs[i], reference[i]) {
							t.Fatalf("chunk=%d iter=%d record %d differs from reference:\n got %+v\nwant %+v", size, iter, i, mvs[i], reference[i])
						}
					}
				}
			}
		})
	}
}

func TestTailDeliveryEverySplit(t *testing.T) {
	for _, tc := range tailStreams {
		if len(tc.input) > 20000 {
			continue
		}
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(tc.input)
			for k := 0; k <= len(data); k++ {
				sched := []int{k, len(data) - k}
				if k == 0 || k == len(data) {
					sched = []int{len(data)}
				}
				mvs, err := runStream(t, &scheduleReader{data: data, sizes: sched}, 0)
				checkRecords(t, tc.input, tc.want, mvs, err)
			}
		})
	}
}

func TestTailDeliveryTiming(t *testing.T) {
	rng := rand.New(rand.NewSource(438))
	delays := []time.Duration{0, time.Microsecond, 5 * time.Microsecond}
	for _, tc := range tailStreams {
		if len(tc.input) > 5000 {
			continue
		}
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			for _, delay := range delays {
				for iter := 0; iter < 30; iter++ {
					size := 1 + rng.Intn(128)
					if iter%7 == 0 {
						size = 4095 + rng.Intn(5)
					}
					r := &splitReader{
						data:  []byte(tc.input),
						size:  size,
						delay: delay,
						yield: iter%3 == 0,
					}
					mvs, err := runStream(t, r, 0)
					checkRecords(t, tc.input, tc.want, mvs, err)
				}
			}
		})
	}
}

func TestTailDeliveryPositionsViaJSON(t *testing.T) {
	input := `{"a":[1,2,{"b":3.5}],"c":"x"} 123 4.5 -6`
	wantTop := []wantRec{
		{`{"a":[1,2,{"b":3.5}],"c":"x"}`, map[string]interface{}{
			"a": []interface{}{float64(1), float64(2), map[string]interface{}{"b": 3.5}},
			"c": "x",
		}, jstream.Object},
		{`123`, float64(123), jstream.Number},
		{`4.5`, 4.5, jstream.Number},
		{`-6`, float64(-6), jstream.Number},
	}
	for _, size := range []int{1, 3, 16, 4095} {
		mvs, err := runStream(t, &splitReader{data: []byte(input), size: size}, 0)
		checkRecords(t, input, wantTop, mvs, err)
		for _, mv := range mvs {
			span := []byte(input[mv.Offset : mv.Offset+mv.Length])
			if !json.Valid(span) {
				t.Errorf("chunk=%d span %q is not valid JSON (mv=%+v)", size, span, mv)
			}
			var v interface{}
			if err := json.Unmarshal(span, &v); err != nil {
				t.Errorf("chunk=%d unmarshal span %q: %v", size, span, err)
			}
		}
	}

	mvs, err := runStream(t, &splitReader{data: []byte(input), size: 2}, -1)
	if err != nil {
		t.Fatal(err)
	}
	if len(mvs) == 0 {
		t.Fatal("expected recursive values")
	}
	for _, mv := range mvs {
		span := []byte(input[mv.Offset : mv.Offset+mv.Length])
		if mv.ValueType == jstream.Object || mv.ValueType == jstream.Array {
			if !json.Valid(span) {
				t.Errorf("container span %q invalid for mv=%+v", span, mv)
			}
		}
		if mv.Offset < 0 || mv.Length <= 0 || mv.Offset+mv.Length > len(input) {
			t.Errorf("position out of range: mv=%+v inputLen=%d", mv, len(input))
		}
	}
}

func TestTailDeliveryKVPositions(t *testing.T) {
	input := `{"id":1,"score":42}`
	for _, size := range []int{1, 2, 5, 4095} {
		mvs, err := runStream(t, &splitReader{data: []byte(input), size: size}, 1, func(d *jstream.Decoder) {
			d.EmitKV()
		})
		if err != nil {
			t.Fatalf("chunk=%d: %v", size, err)
		}
		if len(mvs) != 2 {
			t.Fatalf("chunk=%d: expected 2 KV records, got %+v", size, mvs)
		}
		if got := input[mvs[0].Offset : mvs[0].Offset+mvs[0].Length]; got != `"id":1` {
			t.Errorf("chunk=%d first KV span=%q", size, got)
		}
		if got := input[mvs[1].Offset : mvs[1].Offset+mvs[1].Length]; got != `"score":42` {
			t.Errorf("chunk=%d second KV span=%q", size, got)
		}
		kv, ok := mvs[1].Value.(jstream.KV)
		if !ok || kv.Key != "score" || kv.Value != float64(42) {
			t.Errorf("chunk=%d bad KV value: %#v", size, mvs[1].Value)
		}
	}
}

func TestTailDeliveryObjectAsKVS(t *testing.T) {
	input := `{"z":1,"a":"two","n":-3.5}`
	want := jstream.KVS{
		{Key: "z", Value: float64(1)},
		{Key: "a", Value: "two"},
		{Key: "n", Value: -3.5},
	}
	for _, size := range []int{1, 2, 4, 7, 4095} {
		mvs, err := runStream(t, &splitReader{data: []byte(input), size: size}, 0, func(d *jstream.Decoder) {
			d.ObjectAsKVS()
		})
		if err != nil {
			t.Fatalf("chunk=%d: %v", size, err)
		}
		if len(mvs) != 1 {
			t.Fatalf("chunk=%d: expected one object record, got %+v", size, mvs)
		}
		kvs, ok := mvs[0].Value.(jstream.KVS)
		if !ok {
			t.Fatalf("chunk=%d: expected KVS, got %T", size, mvs[0].Value)
		}
		if !reflect.DeepEqual(kvs, want) {
			t.Errorf("chunk=%d: KVS=%#v want %#v", size, kvs, want)
		}
		if got := input[mvs[0].Offset : mvs[0].Offset+mvs[0].Length]; got != input {
			t.Errorf("chunk=%d: object span=%q", size, got)
		}
	}
}

func TestTailDeliveryCRLFWhitespace(t *testing.T) {
	input := "1\r\n\t2\r\n  3"
	want := []wantRec{
		{`1`, float64(1), jstream.Number},
		{`2`, float64(2), jstream.Number},
		{`3`, float64(3), jstream.Number},
	}
	for _, size := range []int{1, 2, 3, 4095} {
		mvs, err := runStream(t, &splitReader{data: []byte(input), size: size}, 0)
		checkRecords(t, input, want, mvs, err)
	}
}

func TestTailPosConsumed(t *testing.T) {
	for _, tc := range tailStreams {
		for _, size := range []int{1, 3, 4095} {
			d := jstream.NewDecoder(&splitReader{data: []byte(tc.input), size: size}, 0)
			for range d.Stream() {
			}
			if err := d.Err(); err != nil {
				t.Fatalf("%s chunk=%d: %v", tc.name, size, err)
			}
			if d.Pos() != len(tc.input) {
				t.Errorf("%s chunk=%d: Pos=%d want %d", tc.name, size, d.Pos(), len(tc.input))
			}
		}
	}
}

var incompleteInputs = []string{
	``,
	`   `,
	`[`,
	`{`,
	`[1`,
	`[1,`,
	`[1,2`,
	`{"a"`,
	`{"a":`,
	`{"a":1`,
	`{"a":1,`,
	`{"a":1,"b"`,
	`1.`,
	`1.e`,
	`1e`,
	`1e+`,
	`-`,
	`-x`,
	`tru`,
	`fals`,
	`nul`,
	`"abc`,
	`"abc\`,
	"1\n2\n[",
	"1\n2\n{\"a\":",
	`[1,]`,
	`{"a":1,}`,
}

func TestIncompleteInputsError(t *testing.T) {
	for _, in := range incompleteInputs {
		in := in
		t.Run(fmt.Sprintf("%q", in), func(t *testing.T) {
			for _, size := range []int{1, 2, 3, 7, 4095} {
				mvs, err := runStream(t, &splitReader{data: []byte(in), size: size}, -1)
				if in == "" || in == "   " {
					if err != nil {
						t.Errorf("chunk=%d: whitespace-only input should be clean, got %v", size, err)
					}
					if len(mvs) != 0 {
						t.Errorf("chunk=%d: expected no records, got %+v", size, mvs)
					}
					continue
				}
				if err == nil {
					t.Errorf("chunk=%d: expected error for incomplete input %q, got records %+v", size, in, mvs)
					continue
				}
				derr, ok := err.(jstream.DecoderError)
				if !ok {
					t.Errorf("chunk=%d: expected jstream.DecoderError, got %T (%v)", size, err, err)
					continue
				}
				if derr.Error() == "" {
					t.Errorf("chunk=%d: empty error message", size)
				}
			}
		})
	}
}

func TestValidPrefixBeforeTruncation(t *testing.T) {
	in := "1\n2\n[3"
	mvs, err := runStream(t, &splitReader{data: []byte(in), size: 1}, 0)
	if err == nil {
		t.Fatal("expected error for truncated array")
	}
	if len(mvs) != 2 || mvs[0].Value != float64(1) || mvs[1].Value != float64(2) {
		t.Fatalf("expected prefix records [1 2], got %+v (err=%v)", mvs, err)
	}
}

func TestTailDeliveryRaceStress(t *testing.T) {
	input := []byte("1\n2\n345\n1.5\n-9\n[1,2,3]\n{\"a\":1,\"b\":2}\n7")
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g) + 1))
			for iter := 0; iter < 25; iter++ {
				size := 1 + rng.Intn(300)
				r := &splitReader{data: input, size: size, yield: iter%2 == 0}
				d := jstream.NewDecoder(r, 0)
				var got []float64
				for mv := range d.Stream() {
					if f, ok := mv.Value.(float64); ok {
						got = append(got, f)
					}
				}
				if err := d.Err(); err != nil {
					t.Errorf("goroutine %d iter %d: %v", g, iter, err)
					return
				}
				want := []float64{1, 2, 345, 1.5, -9, 7}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("goroutine %d iter %d size %d: got %v want %v", g, iter, size, got, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestReaderErrorPropagation(t *testing.T) {
	data := bytes.Repeat([]byte("["), 900)
	for _, size := range []int{1, 7, 4095} {
		r := &failReader{data: data, failAfter: 900}
		d := jstream.NewDecoder(r, -1)
		var n int
		for range d.Stream() {
			n++
		}
		err := d.Err()
		if err == nil {
			t.Fatalf("size=%d: expected decoder error", size)
		}
		derr, ok := err.(jstream.DecoderError)
		if !ok {
			t.Fatalf("size=%d: expected DecoderError, got %T", size, err)
		}
		if derr.ReaderErr() == nil {
			t.Errorf("size=%d: expected underlying reader error, got %v", size, err)
		}
		if !errors.Is(derr.ReaderErr(), errInjected) {
			t.Errorf("size=%d: reader error %v is not errInjected", size, derr.ReaderErr())
		}
		_ = n
	}
}
