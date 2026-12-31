package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
)

func assertValueEqual(t *testing.T, got, want Value) {
	t.Helper()
	if got.Type != want.Type {
		t.Fatalf("Type = %q, want %q (got=%+v)", got.Type, want.Type, got)
	}
	if got.IsNull != want.IsNull {
		t.Fatalf("IsNull = %v, want %v (got=%+v)", got.IsNull, want.IsNull, got)
	}
	switch want.Type {
	case SimpleString, Error, BulkString:
		if !want.IsNull && !bytes.Equal(got.Bulk, want.Bulk) {
			t.Fatalf("Bulk = %q, want %q", got.Bulk, want.Bulk)
		}
	case Integer:
		if got.Int != want.Int {
			t.Fatalf("Int = %d, want %d", got.Int, want.Int)
		}
	case Array:
		if !want.IsNull {
			if len(got.Array) != len(want.Array) {
				t.Fatalf("len(Array) = %d, want %d (got=%+v)", len(got.Array), len(want.Array), got.Array)
			}
			for i := range want.Array {
				assertValueEqual(t, got.Array[i], want.Array[i])
			}
		}
	}
}

func TestReadValueValid(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  Value
	}{
		{
			name:  "simple_string_pong",
			input: "+PONG\r\n",
			want:  Value{Type: SimpleString, Bulk: []byte("PONG")},
		},
		{
			name:  "simple_string_empty",
			input: "+\r\n",
			want:  Value{Type: SimpleString, Bulk: []byte("")},
		},
		{
			name:  "error_message",
			input: "-ERR unknown command\r\n",
			want:  Value{Type: Error, Bulk: []byte("ERR unknown command")},
		},
		{
			name:  "integer_zero",
			input: ":0\r\n",
			want:  Value{Type: Integer, Int: 0},
		},
		{
			name:  "integer_negative",
			input: ":-2\r\n",
			want:  Value{Type: Integer, Int: -2},
		},
		{
			name:  "integer_max_int64",
			input: ":9223372036854775807\r\n",
			want:  Value{Type: Integer, Int: 9223372036854775807},
		},
		{
			name:  "bulk_string_normal",
			input: "$3\r\nbar\r\n",
			want:  Value{Type: BulkString, Bulk: []byte("bar")},
		},
		{
			name:  "bulk_string_empty_not_null",
			input: "$0\r\n\r\n",
			want:  Value{Type: BulkString, Bulk: []byte(""), IsNull: false},
		},
		{
			name:  "bulk_string_null",
			input: "$-1\r\n",
			want:  Value{Type: BulkString, IsNull: true},
		},
		{
			name:  "bulk_string_binary_safe_with_crlf_and_nul",
			input: "$6\r\na\r\nb\x00c\r\n",
			want:  Value{Type: BulkString, Bulk: []byte("a\r\nb\x00c")},
		},
		{
			name:  "array_empty_not_null",
			input: "*0\r\n",
			want:  Value{Type: Array, Array: []Value{}, IsNull: false},
		},
		{
			name:  "array_null",
			input: "*-1\r\n",
			want:  Value{Type: Array, IsNull: true},
		},
		{
			name:  "array_get_command",
			input: "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n",
			want: Value{
				Type: Array,
				Array: []Value{
					{Type: BulkString, Bulk: []byte("GET")},
					{Type: BulkString, Bulk: []byte("foo")},
				},
			},
		},
		{
			name:  "array_nested_mixed",
			input: "*2\r\n*2\r\n:1\r\n+hi\r\n$-1\r\n",
			want: Value{
				Type: Array,
				Array: []Value{
					{
						Type: Array,
						Array: []Value{
							{Type: Integer, Int: 1},
							{Type: SimpleString, Bulk: []byte("hi")},
						},
					},
					{Type: BulkString, IsNull: true},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tc.input))
			got, err := ReadValue(r)
			if err != nil {
				t.Fatalf("ReadValue(%q) unexpected error: %v", tc.input, err)
			}
			assertValueEqual(t, got, tc.want)
		})
	}
}

func TestReadValueErrorsAndTruncation(t *testing.T) {
	t.Run("clean_eof_on_empty_stream", func(t *testing.T) {
		r := bufio.NewReader(strings.NewReader(""))
		_, err := ReadValue(r)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want io.EOF", err)
		}
	})

	truncated := []struct {
		name  string
		input string
	}{
		{"simple_string_no_crlf", "+OK"},
		{"simple_string_only_cr", "+OK\r"},
		{"error_no_crlf", "-ERR"},
		{"integer_no_crlf", ":123"},
		{"bulk_header_only", "$5\r\n"},
		{"bulk_partial_payload", "$5\r\nabc"},
		{"bulk_missing_final_lf", "$5\r\nabcde\r"},
		{"array_missing_second_element", "*2\r\n$3\r\nGET\r\n"},
	}

	for _, tc := range truncated {
		t.Run("truncated/"+tc.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tc.input))
			_, err := ReadValue(r)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("ReadValue(%q) err = %v, want io.ErrUnexpectedEOF", tc.input, err)
			}
		})
	}

	invalid := []struct {
		name  string
		input string
	}{
		{"unknown_prefix", "?hello\r\n"},
		{"simple_string_missing_cr", "+OK\n"},
		{"simple_string_letter_r_trap", "+bar\n"},
		{"simple_string_embedded_cr", "+a\rb\r\n"},
		{"error_missing_cr", "-ERR\n"},
		{"error_embedded_cr", "-ERR\rbad\r\n"},
		{"integer_missing_cr", ":123\n"},
		{"integer_non_numeric", ":abc\r\n"},
		{"integer_empty", ":\r\n"},
		{"bulk_negative_len", "$-2\r\n"},
		{"bulk_large_negative_len", "$-100\r\n"},
		{"bulk_non_numeric_len", "$abc\r\n"},
		{"bulk_too_large_oom_guard", "$999999999999\r\n"},
		{"bulk_max_int64_overflow_guard", "$9223372036854775807\r\n"},
		{"bulk_bad_crlf_suffix", "$3\r\nbarXX"},
		{"bulk_bad_lf_suffix", "$3\r\nbar\rX"},
		{"bulk_bad_cr_suffix", "$3\r\nbarX\n"},
		{"array_negative_len", "*-2\r\n"},
		{"array_large_negative_len", "*-100\r\n"},
		{"array_non_numeric_len", "*abc\r\n"},
		{"array_too_large_oom_guard", "*999999999999\r\n"},
	}

	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tc.input))
			got, err := ReadValue(r)
			if err == nil {
				t.Fatalf("ReadValue(%q) succeeded with %+v, want error", tc.input, got)
			}
			if errors.Is(err, io.EOF) {
				t.Fatalf("ReadValue(%q) returned raw io.EOF, want syntax/protocol error", tc.input)
			}
		})
	}
}

type oneByteReader struct {
	r io.Reader
}

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestReadValueStickyAndFragmentedPackets(t *testing.T) {
	// 3 pipelined commands concatenated together (sticky packet),
	// fed 1 byte at a time (extreme half-packet fragmentation) through a tiny 16-byte buffer.
	stream := "*1\r\n$4\r\nPING\r\n" +
		"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\na\r\nb\r\n" +
		"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"

	wants := []Value{
		{
			Type:  Array,
			Array: []Value{{Type: BulkString, Bulk: []byte("PING")}},
		},
		{
			Type: Array,
			Array: []Value{
				{Type: BulkString, Bulk: []byte("SET")},
				{Type: BulkString, Bulk: []byte("k")},
				{Type: BulkString, Bulk: []byte("a\r\nb")},
			},
		},
		{
			Type: Array,
			Array: []Value{
				{Type: BulkString, Bulk: []byte("GET")},
				{Type: BulkString, Bulk: []byte("k")},
			},
		},
	}

	r := bufio.NewReaderSize(&oneByteReader{r: strings.NewReader(stream)}, 16)
	for i, want := range wants {
		got, err := ReadValue(r)
		if err != nil {
			t.Fatalf("command #%d unexpected error: %v", i+1, err)
		}
		assertValueEqual(t, got, want)
	}

	if _, err := ReadValue(r); !errors.Is(err, io.EOF) {
		t.Fatalf("after 3 pipelined commands, err = %v, want io.EOF", err)
	}
}

func TestWriteValueValid(t *testing.T) {
	tests := []struct {
		name string
		val  Value
		want string
	}{
		{
			name: "simple_string_pong",
			val:  Value{Type: SimpleString, Bulk: []byte("PONG")},
			want: "+PONG\r\n",
		},
		{
			name: "simple_string_empty",
			val:  Value{Type: SimpleString, Bulk: []byte("")},
			want: "+\r\n",
		},
		{
			name: "error_message",
			val:  Value{Type: Error, Bulk: []byte("ERR bad arg")},
			want: "-ERR bad arg\r\n",
		},
		{
			name: "integer_zero",
			val:  Value{Type: Integer, Int: 0},
			want: ":0\r\n",
		},
		{
			name: "integer_negative",
			val:  Value{Type: Integer, Int: -2},
			want: ":-2\r\n",
		},
		{
			name: "bulk_string_normal",
			val:  Value{Type: BulkString, Bulk: []byte("hello")},
			want: "$5\r\nhello\r\n",
		},
		{
			name: "bulk_string_empty_not_null",
			val:  Value{Type: BulkString, Bulk: []byte("")},
			want: "$0\r\n\r\n",
		},
		{
			name: "bulk_string_null",
			val:  Value{Type: BulkString, IsNull: true},
			want: "$-1\r\n",
		},
		{
			name: "bulk_string_binary_safe",
			val:  Value{Type: BulkString, Bulk: []byte("a\r\nb\x00c")},
			want: "$6\r\na\r\nb\x00c\r\n",
		},
		{
			name: "array_empty_not_null",
			val:  Value{Type: Array, Array: []Value{}},
			want: "*0\r\n",
		},
		{
			name: "array_null",
			val:  Value{Type: Array, IsNull: true},
			want: "*-1\r\n",
		},
		{
			name: "array_nested_mixed",
			val: Value{
				Type: Array,
				Array: []Value{
					{Type: SimpleString, Bulk: []byte("OK")},
					{Type: BulkString, IsNull: true},
					{
						Type: Array,
						Array: []Value{
							{Type: Integer, Int: 42},
							{Type: BulkString, Bulk: []byte("bar")},
						},
					},
				},
			},
			want: "*3\r\n+OK\r\n$-1\r\n*2\r\n:42\r\n$3\r\nbar\r\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteValue(&buf, tc.val); err != nil {
				t.Fatalf("WriteValue(%+v) unexpected error: %v", tc.val, err)
			}
			if buf.String() != tc.want {
				t.Fatalf("WriteValue(%+v) = %q, want %q", tc.val, buf.String(), tc.want)
			}
		})
	}
}

type failWriter struct {
	failAfter int
	writes    int
}

func (f *failWriter) Write(p []byte) (int, error) {
	f.writes++
	if f.writes > f.failAfter {
		return 0, errors.New("broken pipe")
	}
	return len(p), nil
}

func TestWriteValueErrors(t *testing.T) {
	invalidVals := []struct {
		name string
		val  Value
	}{
		{"unknown_type", Value{Type: '?'}},
		{"simple_string_with_cr", Value{Type: SimpleString, Bulk: []byte("a\rb")}},
		{"simple_string_with_lf", Value{Type: SimpleString, Bulk: []byte("a\nb")}},
		{"error_with_cr", Value{Type: Error, Bulk: []byte("ERR\rbad")}},
		{"error_with_lf", Value{Type: Error, Bulk: []byte("ERR\nbad")}},
		{
			"array_with_invalid_child",
			Value{
				Type: Array,
				Array: []Value{
					{Type: SimpleString, Bulk: []byte("OK")},
					{Type: SimpleString, Bulk: []byte("bad\nchild")},
				},
			},
		},
	}

	for _, tc := range invalidVals {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteValue(&buf, tc.val); err == nil {
				t.Fatalf("WriteValue(%+v) succeeded with %q, want error", tc.val, buf.String())
			}
		})
	}

	t.Run("array_propagates_writer_error", func(t *testing.T) {
		val := Value{
			Type: Array,
			Array: []Value{
				{Type: SimpleString, Bulk: []byte("OK")},
				{Type: BulkString, Bulk: []byte("bar")},
			},
		}
		var full bytes.Buffer
		if err := WriteValue(&full, val); err != nil {
			t.Fatalf("baseline WriteValue failed: %v", err)
		}
		// Succeeding on first N writes and failing on the next must always return an error.
		for limit := range 10 {
			fw := &failWriter{failAfter: limit}
			err := WriteValue(fw, val)
			if fw.writes > limit && err == nil {
				t.Fatalf("limit=%d: writer failed on write #%d but WriteValue returned nil", limit, fw.writes)
			}
		}
	})
}

func TestRoundTrip(t *testing.T) {
	values := []Value{
		{Type: SimpleString, Bulk: []byte("PONG")},
		{Type: Error, Bulk: []byte("ERR wrong number of arguments")},
		{Type: Integer, Int: -123456},
		{Type: BulkString, Bulk: []byte("hello\r\n\x00world")},
		{Type: BulkString, Bulk: []byte("")},
		{Type: BulkString, IsNull: true},
		{Type: Array, Array: []Value{}},
		{Type: Array, IsNull: true},
		{
			Type: Array,
			Array: []Value{
				{Type: BulkString, Bulk: []byte("SET")},
				{Type: BulkString, Bulk: []byte("k")},
				{Type: BulkString, Bulk: []byte("v\r\n2")},
			},
		},
	}

	var buf bytes.Buffer
	for i, v := range values {
		if err := WriteValue(&buf, v); err != nil {
			t.Fatalf("encode #%d failed: %v", i, err)
		}
	}

	r := bufio.NewReader(&buf)
	for i, want := range values {
		got, err := ReadValue(r)
		if err != nil {
			t.Fatalf("decode #%d failed: %v", i, err)
		}
		assertValueEqual(t, got, want)
	}
	if _, err := ReadValue(r); !errors.Is(err, io.EOF) {
		t.Fatalf("trailing bytes after round-trip: err = %v, want io.EOF", err)
	}
}

func TestReadCommandValidAndErrors(t *testing.T) {
	t.Run("valid_commands_and_dst_reuse", func(t *testing.T) {
		raw := "*1\r\n$4\r\nPING\r\n" +
			"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$8\r\na\r\nb\x00cde\r\n"
		r := bufio.NewReader(strings.NewReader(raw))
		dst := make([][]byte, 0, 8)

		args, err := ReadCommand(r, dst)
		if err != nil {
			t.Fatalf("ReadCommand #1 failed: %v", err)
		}
		if len(args) != 1 || string(args[0]) != "PING" {
			t.Fatalf("cmd #1 = %q, want [PING]", args)
		}

		dst = args
		args, err = ReadCommand(r, dst)
		if err != nil {
			t.Fatalf("ReadCommand #2 failed: %v", err)
		}
		if len(args) != 3 || string(args[0]) != "SET" || string(args[1]) != "key" || string(args[2]) != "a\r\nb\x00cde" {
			t.Fatalf("cmd #2 = %q, want [SET key a\\r\\nb\\x00cde]", args)
		}

		// Clean EOF at next command boundary must stay io.EOF (not ErrInvalidCommand or ErrUnexpectedEOF).
		_, err = ReadCommand(r, args)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("clean EOF: err = %v, want io.EOF", err)
		}
		if errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("clean EOF must not match ErrInvalidCommand")
		}
	})

	t.Run("invalid_command_frames_match_sentinel", func(t *testing.T) {
		cases := []struct {
			name string
			raw  string
		}{
			{"empty_array", "*0\r\n"},
			{"null_array", "*-1\r\n"},
			{"top_simple_string", "+PING\r\n"},
			{"top_error", "-ERR\r\n"},
			{"top_integer", ":1\r\n"},
			{"top_bulk_string", "$4\r\nPING\r\n"},
			{"null_bulk_elem", "*1\r\n$-1\r\n"},
			{"nested_array_elem", "*1\r\n*1\r\n$4\r\nPING\r\n"},
			{"simple_string_elem", "*1\r\n+PING\r\n"},
			{"integer_elem", "*1\r\n:42\r\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := ReadCommand(bufio.NewReader(strings.NewReader(tc.raw)), nil)
				if !errors.Is(err, ErrInvalidCommand) {
					t.Fatalf("ReadCommand(%q) err = %v, want ErrInvalidCommand", tc.raw, err)
				}
			})
		}
	})

	t.Run("syntax_and_truncation_do_not_match_invalid_command", func(t *testing.T) {
		cases := []struct {
			name    string
			raw     string
			wantEOF bool
		}{
			{"garbage_prefix", "?garbage\r\n", false},
			{"garbage_elem_prefix", "*1\r\n?bad\r\n", false},
			{"array_len_lt_minus_1", "*-2\r\n", false},
			{"array_len_overflow_cap", "*1048577\r\n", false},
			{"bulk_len_lt_minus_1", "*1\r\n$-2\r\n", false},
			{"bulk_len_max_int64", "*1\r\n$9223372036854775807\r\n", false},
			{"truncated_after_star", "*1\r\n", true},
			{"truncated_mid_bulk", "*1\r\n$4\r\nPI", true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := ReadCommand(bufio.NewReader(strings.NewReader(tc.raw)), nil)
				if err == nil {
					t.Fatalf("ReadCommand(%q) unexpectedly succeeded", tc.raw)
				}
				if errors.Is(err, ErrInvalidCommand) {
					t.Fatalf("ReadCommand(%q) err = %v, must NOT match ErrInvalidCommand", tc.raw, err)
				}
				if tc.wantEOF && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("ReadCommand(%q) err = %v, want io.ErrUnexpectedEOF", tc.raw, err)
				}
			})
		}
	})
}

func TestReadValueAndCommandAntiOOMAndChunkedRead(t *testing.T) {
	t.Run("chunked_read_over_4kb_payload", func(t *testing.T) {
		payload := bytes.Repeat([]byte("ab\r\n\x00cd"), 1500) // 10,500 bytes (> 4096)
		raw := fmt.Sprintf("$%d\r\n%s\r\n", len(payload), payload)

		v, err := ReadValue(bufio.NewReader(strings.NewReader(raw)))
		if err != nil {
			t.Fatalf("ReadValue(>4KB) failed: %v", err)
		}
		if v.Type != BulkString || !bytes.Equal(v.Bulk, payload) {
			t.Fatalf("ReadValue(>4KB) payload mismatch: got len=%d, want len=%d", len(v.Bulk), len(payload))
		}

		cmdRaw := fmt.Sprintf("*2\r\n$4\r\nECHO\r\n%s", raw)
		args, err := ReadCommand(bufio.NewReader(strings.NewReader(cmdRaw)), nil)
		if err != nil {
			t.Fatalf("ReadCommand(>4KB) failed: %v", err)
		}
		if len(args) != 2 || string(args[0]) != "ECHO" || !bytes.Equal(args[1], payload) {
			t.Fatalf("ReadCommand(>4KB) mismatch: args len=%d, arg1 len=%d", len(args), len(args[1]))
		}
	})

	t.Run("depth_limit_allows_max_and_rejects_deeper", func(t *testing.T) {
		okRaw := strings.Repeat("*1\r\n", MaxNestDepth) + "$2\r\nok\r\n"
		if _, err := ReadValue(bufio.NewReader(strings.NewReader(okRaw))); err != nil {
			t.Fatalf("ReadValue at MaxNestDepth (%d) failed: %v", MaxNestDepth, err)
		}

		badRaw := strings.Repeat("*1\r\n", MaxNestDepth+1) + "$2\r\nok\r\n"
		if _, err := ReadValue(bufio.NewReader(strings.NewReader(badRaw))); err == nil {
			t.Fatalf("ReadValue at MaxNestDepth+1 (%d) unexpectedly succeeded", MaxNestDepth+1)
		}
	})

	t.Run("declared_huge_headers_with_eof_do_not_preallocate", func(t *testing.T) {
		cases := []struct {
			name string
			fn   func() error
		}{
			{
				name: "ReadValue_array_1M_eof",
				fn: func() error {
					_, err := ReadValue(bufio.NewReader(strings.NewReader("*1048576\r\n")))
					return err
				},
			},
			{
				name: "ReadValue_nested_100x_1M_eof",
				fn: func() error {
					_, err := ReadValue(bufio.NewReader(strings.NewReader(strings.Repeat("*1048576\r\n", 100))))
					return err
				},
			},
			{
				name: "ReadValue_bulk_64MB_eof",
				fn: func() error {
					_, err := ReadValue(bufio.NewReader(strings.NewReader("$67108860\r\n")))
					return err
				},
			},
			{
				name: "ReadCommand_array_1M_eof",
				fn: func() error {
					_, err := ReadCommand(bufio.NewReader(strings.NewReader("*1048576\r\n")), nil)
					return err
				},
			},
			{
				name: "ReadCommand_bulk_64MB_eof",
				fn: func() error {
					_, err := ReadCommand(bufio.NewReader(strings.NewReader("*1\r\n$67108860\r\n")), nil)
					return err
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var m1, m2 runtime.MemStats
				runtime.ReadMemStats(&m1)
				err := tc.fn()
				runtime.ReadMemStats(&m2)

				if err == nil {
					t.Fatalf("%s unexpectedly succeeded", tc.name)
				}
				allocBytes := m2.TotalAlloc - m1.TotalAlloc
				const maxAllowedAlloc = 2 * 1024 * 1024 // 2MB ceiling vs 64MB~7.5GB pre-alloc attack
				if allocBytes > maxAllowedAlloc {
					t.Fatalf("%s allocated %d bytes (> %d bytes limit)", tc.name, allocBytes, maxAllowedAlloc)
				}
			})
		}
	})

	t.Run("read_command_cumulative_total_bytes_limit", func(t *testing.T) {
		halfPlusOne := MaxCommandBytes/2 + 1
		// Stream: 1st bulk is valid (halfPlusOne bytes), 2nd bulk header alone pushes sum > MaxCommandBytes
		// and must be rejected BEFORE attempting to read the 2nd payload.
		r := io.MultiReader(
			strings.NewReader(fmt.Sprintf("*2\r\n$%d\r\n", halfPlusOne)),
			io.LimitReader(zeroReader{}, halfPlusOne),
			strings.NewReader(fmt.Sprintf("\r\n$%d\r\n", halfPlusOne)),
		)
		_, err := ReadCommand(bufio.NewReader(r), nil)
		if err == nil {
			t.Fatalf("ReadCommand exceeding MaxCommandBytes unexpectedly succeeded")
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected cumulative command size error before reading 2nd payload, got %v", err)
		}
	})
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}
