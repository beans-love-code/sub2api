package requestaudit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateRecordStreamCopiesAndValidatesLargeRecord(t *testing.T) {
	largeValue := strings.Repeat(`large-value-\"with-braces-{[]}-`, 128*1024)
	payload := []byte(`{"schema_version":2,"request_id":"req-large","payload":"` + largeValue + `"}`)
	index := streamTestIndex(payload, "req-large")
	reader := &boundedReadSizeReader{reader: bytes.NewReader(payload), maxReadSize: 64 * 1024}
	var sink bytes.Buffer

	result, err := ValidateRecordStream(context.Background(), reader, index, &sink)

	require.NoError(t, err)
	require.Equal(t, index.FileSize, result.Size)
	require.Equal(t, index.SHA256, result.SHA256)
	require.Equal(t, payload, sink.Bytes())
	require.LessOrEqual(t, reader.largestReadSize, reader.maxReadSize)
}

func TestValidateRecordStreamAllowsTrailingWhitespaceAndRejectsTrailingData(t *testing.T) {
	t.Run("whitespace", func(t *testing.T) {
		payload := []byte("{\"schema_version\":2,\"request_id\":\"req-space\"}\n\t ")
		result, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-space"), io.Discard)
		require.NoError(t, err)
		require.Equal(t, int64(len(payload)), result.Size)
	})

	t.Run("non whitespace", func(t *testing.T) {
		payload := []byte(`{"schema_version":2,"request_id":"req-junk"}garbage`)
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-junk"), io.Discard)
		require.ErrorIs(t, err, ErrRecordIntegrity)
		require.Contains(t, err.Error(), "invalid json")
	})
}

func TestValidateRecordStreamRejectsFileSizeMismatch(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-size"}`)
	index := streamTestIndex(payload, "req-size")
	index.FileSize++

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard)

	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.Contains(t, err.Error(), "file size mismatch")
}

func TestValidateRecordStreamRejectsSHA256Mismatch(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-sha"}`)
	index := streamTestIndex(payload, "req-sha")
	index.SHA256 = strings.Repeat("0", sha256.Size*2)

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard)

	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.Contains(t, err.Error(), "sha256 mismatch")
}

func TestValidateRecordStreamRejectsSchemaVersionMismatch(t *testing.T) {
	payload := []byte(`{"schema_version":1,"request_id":"req-schema"}`)

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-schema"), io.Discard)

	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.Contains(t, err.Error(), "unsupported schema version")
}

func TestValidateRecordStreamRejectsRequestIDMismatch(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-record"}`)

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-index"), io.Discard)

	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.Contains(t, err.Error(), "request id mismatch")
}

func TestValidateRecordStreamReturnsSinkFailureAndStopsReading(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-sink","payload":"` + strings.Repeat("x", 2*1024*1024) + `"}`)
	reader := &countingReader{reader: bytes.NewReader(payload)}
	sinkErr := errors.New("sink unavailable")

	_, err := ValidateRecordStream(context.Background(), reader, streamTestIndex(payload, "req-sink"), errorWriter{err: sinkErr})

	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.ErrorIs(t, err, sinkErr)
	require.Less(t, reader.bytesRead, len(payload))
}

func TestValidateRecordStreamHonorsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := &countingReader{reader: strings.NewReader(`{"schema_version":2,"request_id":"req-cancel"}`)}

	_, err := ValidateRecordStream(ctx, reader, FileIndex{RequestID: "req-cancel"}, io.Discard)

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrRecordIntegrity)
	require.Zero(t, reader.bytesRead)
}

func TestValidateRecordStreamOnlyCapturesEscapedTopLevelIdentityFields(t *testing.T) {
	payload := []byte(`{
		"nested":{"schema_version":1,"request_id":"wrong-nested","text":"escaped \"request_id\" and {[]} "},
		"items":[{"schema_version":9},["request_id",{"request_id":"also-wrong"}]],
		"schema\u005fversion":2,
		"request_\u0069d":"req-\u0031"
	}`)
	require.True(t, json.Valid(payload), "test fixture must be valid JSON")
	index := streamTestIndex(payload, "req-1")
	var sink bytes.Buffer

	result, err := ValidateRecordStream(context.Background(), &oneByteReader{reader: bytes.NewReader(payload)}, index, &sink)

	require.NoError(t, err)
	require.Equal(t, index.FileSize, result.Size)
	require.Equal(t, index.SHA256, result.SHA256)
	require.Equal(t, payload, sink.Bytes())
}

func TestValidateRecordStreamUsesLastRepeatedTopLevelIdentityField(t *testing.T) {
	payload := []byte(`{"schema_version":1,"request_id":"wrong","schema_version":2,"request_id":"req-last"}`)

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-last"), io.Discard)

	require.NoError(t, err)
}

func TestValidateRecordStreamAcceptsUTF8AndSurrogatePairs(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"请求-\uD83D\uDE80"}`)
	index := streamTestIndex(payload, "请求-🚀")

	_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard)

	require.NoError(t, err)
}

func TestValidateRecordStreamHandlesReaderTerminalErrorAndSinkShortWrite(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-reader"}`)
	t.Run("data with EOF", func(t *testing.T) {
		reader := &dataThenErrorReader{data: payload, err: io.EOF}
		_, err := ValidateRecordStream(context.Background(), reader, streamTestIndex(payload, "req-reader"), io.Discard)
		require.NoError(t, err)
	})

	t.Run("data with non EOF error", func(t *testing.T) {
		readErr := errors.New("reader failed after data")
		reader := &dataThenErrorReader{data: payload, err: readErr}
		_, err := ValidateRecordStream(context.Background(), reader, streamTestIndex(payload, "req-reader"), io.Discard)
		require.ErrorIs(t, err, ErrRecordIntegrity)
		require.ErrorIs(t, err, readErr)
	})

	t.Run("short sink write", func(t *testing.T) {
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req-reader"), shortWriter{})
		require.ErrorIs(t, err, ErrRecordIntegrity)
		require.ErrorIs(t, err, io.ErrShortWrite)
	})
}

func TestValidateRecordStreamRejectsInvalidUTF8(t *testing.T) {
	t.Run("invalid utf8", func(t *testing.T) {
		payload := append([]byte(`{"schema_version":2,"request_id":"req","value":"`), 0xff)
		payload = append(payload, []byte(`"}`)...)
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req"), io.Discard)
		require.ErrorIs(t, err, ErrRecordIntegrity)
		require.Contains(t, err.Error(), "invalid json")
	})
}

func TestValidateRecordStreamNestingDepthBoundary(t *testing.T) {
	const safeMaximumDepth = 256
	buildPayload := func(nestedArrays int) []byte {
		return []byte(`{"schema_version":2,"request_id":"req","value":` +
			strings.Repeat("[", nestedArrays) + `0` + strings.Repeat("]", nestedArrays) + `}`)
	}

	t.Run("maximum allowed depth", func(t *testing.T) {
		// The top-level object is depth 1, so 255 nested arrays reach depth 256.
		payload := buildPayload(safeMaximumDepth - 1)
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req"), io.Discard)
		require.NoError(t, err)
	})

	t.Run("first rejected depth", func(t *testing.T) {
		// One more nested array reaches depth 257 and must be rejected.
		payload := buildPayload(safeMaximumDepth)
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req"), io.Discard)
		require.ErrorIs(t, err, ErrRecordIntegrity)
		require.Contains(t, err.Error(), "maximum nesting depth exceeded")
	})
}

func TestValidateRecordStreamCapturedStringAllocationsRemainBounded(t *testing.T) {
	const (
		smallStringSize = 16
		largeStringSize = 64 * 1024
		allocationSlack = 4
	)

	t.Run("request id", func(t *testing.T) {
		smallRequestID := strings.Repeat("r", smallStringSize)
		largeRequestID := strings.Repeat("r", largeStringSize)
		smallPayload := []byte(`{"schema_version":2,"request_id":"` + smallRequestID + `"}`)
		largePayload := []byte(`{"schema_version":2,"request_id":"` + largeRequestID + `"}`)

		smallAllocs := streamValidationAllocs(t, smallPayload, smallRequestID)
		largeAllocs := streamValidationAllocs(t, largePayload, largeRequestID)

		require.LessOrEqual(t, largeAllocs, smallAllocs+allocationSlack,
			"request_id allocations must not grow with decoded string length")
	})

	t.Run("unknown top-level key", func(t *testing.T) {
		smallPayload := []byte(`{"` + strings.Repeat("x", smallStringSize) + `":null,"schema_version":2,"request_id":"req"}`)
		largePayload := []byte(`{"` + strings.Repeat("x", largeStringSize) + `":null,"schema_version":2,"request_id":"req"}`)

		smallAllocs := streamValidationAllocs(t, smallPayload, "req")
		largeAllocs := streamValidationAllocs(t, largePayload, "req")

		require.LessOrEqual(t, largeAllocs, smallAllocs+allocationSlack,
			"top-level key allocations must not grow with decoded string length")
	})
}

func TestValidateRecordStreamRejectsInvalidJSONSyntax(t *testing.T) {
	tests := map[string]string{
		"unclosed object":    `{"schema_version":2,"request_id":"req"`,
		"invalid escape":     `{"schema_version":2,"request_id":"req\x"}`,
		"control in string":  "{\"schema_version\":2,\"request_id\":\"req\nraw\"}",
		"invalid number":     `{"schema_version":2,"request_id":"req","value":01}`,
		"invalid literal":    `{"schema_version":2,"request_id":"req","value":truth}`,
		"trailing comma":     `{"schema_version":2,"request_id":"req",}`,
		"unpaired surrogate": `{"schema_version":2,"request_id":"req","value":"\uD800"}`,
	}
	for name, input := range tests {
		t.Run(name, func(t *testing.T) {
			payload := []byte(input)
			_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), streamTestIndex(payload, "req"), io.Discard)
			require.ErrorIs(t, err, ErrRecordIntegrity)
			require.Contains(t, err.Error(), "invalid json")
		})
	}
}

func BenchmarkValidateRecordStream(b *testing.B) {
	for _, size := range []int{64 * 1024, 8 * 1024 * 1024} {
		b.Run(fmt.Sprintf("string-%dKiB", size/1024), func(b *testing.B) {
			payload := []byte(`{"schema_version":2,"request_id":"req-bench","payload":"` + strings.Repeat("x", size) + `"}`)
			index := streamTestIndex(payload, "req-bench")
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for range b.N {
				if _, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	b.Run("captured-request-id-64KiB", func(b *testing.B) {
		requestID := strings.Repeat("r", 64*1024)
		payload := []byte(`{"schema_version":2,"request_id":"` + requestID + `"}`)
		index := streamTestIndex(payload, requestID)
		b.ReportAllocs()
		b.SetBytes(int64(len(payload)))
		b.ResetTimer()
		for range b.N {
			if _, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("unknown-top-level-key-64KiB", func(b *testing.B) {
		payload := []byte(`{"` + strings.Repeat("x", 64*1024) + `":null,"schema_version":2,"request_id":"req"}`)
		index := streamTestIndex(payload, "req")
		b.ReportAllocs()
		b.SetBytes(int64(len(payload)))
		b.ResetTimer()
		for range b.N {
			if _, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func streamValidationAllocs(t *testing.T, payload []byte, requestID string) float64 {
	t.Helper()
	index := streamTestIndex(payload, requestID)
	return testing.AllocsPerRun(3, func() {
		_, err := ValidateRecordStream(context.Background(), bytes.NewReader(payload), index, io.Discard)
		require.NoError(t, err)
	})
}

func streamTestIndex(payload []byte, requestID string) FileIndex {
	digest := sha256.Sum256(payload)
	return FileIndex{
		RequestID: requestID,
		FileSize:  int64(len(payload)),
		SHA256:    hex.EncodeToString(digest[:]),
	}
}

type boundedReadSizeReader struct {
	reader          io.Reader
	maxReadSize     int
	largestReadSize int
}

func (r *boundedReadSizeReader) Read(p []byte) (int, error) {
	if len(p) > r.maxReadSize {
		return 0, fmt.Errorf("read buffer %d exceeds maximum %d", len(p), r.maxReadSize)
	}
	if len(p) > r.largestReadSize {
		r.largestReadSize = len(p)
	}
	return r.reader.Read(p)
}

type countingReader struct {
	reader    io.Reader
	bytesRead int
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.bytesRead += n
	return n, err
}

type oneByteReader struct {
	reader io.Reader
}

func (r *oneByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.reader.Read(p)
}

type errorWriter struct {
	err error
}

func (w errorWriter) Write([]byte) (int, error) {
	return 0, w.err
}

type dataThenErrorReader struct {
	data []byte
	err  error
	done bool
}

func (r *dataThenErrorReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, r.err
	}
	r.done = true
	n := copy(p, r.data)
	return n, r.err
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) {
	return len(p) - 1, nil
}
