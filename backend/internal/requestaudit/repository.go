package requestaudit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrUnsafeFilePath = errors.New("request audit file path must be relative to root directory")
var ErrRecordIntegrity = errors.New("request audit record failed integrity validation")

type FileIndex struct {
	ID               int64     `json:"id"`
	RequestID        string    `json:"request_id"`
	SessionID        string    `json:"session_id,omitempty"`
	SessionSource    string    `json:"session_source,omitempty"`
	UserID           int64     `json:"user_id"`
	APIKeyID         int64     `json:"api_key_id"`
	GroupID          *int64    `json:"group_id,omitempty"`
	AccountID        *int64    `json:"account_id,omitempty"`
	Protocol         string    `json:"protocol"`
	Endpoint         string    `json:"endpoint"`
	RequestedModel   string    `json:"requested_model"`
	UpstreamModel    string    `json:"upstream_model"`
	IsStream         bool      `json:"is_stream"`
	StatusCode       int       `json:"status_code"`
	Complete         bool      `json:"complete"`
	CompletionReason string    `json:"completion_reason"`
	SchemaVersion    int       `json:"schema_version"`
	FilePath         string    `json:"file_path"`
	StorageNodeID    string    `json:"storage_node_id"`
	StorageVolumeID  string    `json:"storage_volume_id,omitempty"`
	FileSize         int64     `json:"file_size"`
	SHA256           string    `json:"sha256"`
	CreatedAt        time.Time `json:"created_at"`
	NodeID           string    `json:"node_id"`
	NodeName         string    `json:"node_name"`
	NodeIP           string    `json:"node_ip"`
}

type FileFilter struct {
	Protocol       string     `json:"protocol,omitempty"`
	RequestedModel string     `json:"requested_model,omitempty"`
	UserID         int64      `json:"user_id,omitempty"`
	APIKeyID       int64      `json:"api_key_id,omitempty"`
	GroupID        int64      `json:"group_id,omitempty"`
	RequestID      string     `json:"request_id,omitempty"`
	SessionID      string     `json:"session_id,omitempty"`
	NodeID         string     `json:"node_id,omitempty"`
	CreatedFrom    *time.Time `json:"created_from,omitempty"`
	CreatedTo      *time.Time `json:"created_to,omitempty"`
	Limit          int        `json:"-"`
	Offset         int        `json:"-"`
}

type FilePage struct {
	Items []FileIndex `json:"items"`
	Total int64       `json:"total"`
}

type FileSummary struct {
	Count int64 `json:"count"`
	Bytes int64 `json:"bytes"`
}

type TreeEntry struct {
	Protocol string `json:"protocol"`
	Model    string `json:"model"`
	Date     string `json:"date"`
	Count    int64  `json:"count"`
	Bytes    int64  `json:"bytes"`
}

type NodeSummary struct {
	NodeID   string `json:"node_id"`
	NodeName string `json:"node_name"`
	NodeIP   string `json:"node_ip"`
	Count    int64  `json:"count"`
	Bytes    int64  `json:"bytes"`
}

type IndexWriter interface {
	Upsert(context.Context, FileIndex) (int64, error)
}

type BatchIndexWriter interface {
	UpsertBatch(context.Context, []FileIndex) error
}

// ModelCatalogRepository is the narrow read boundary used by configuration
// screens that only need the distinct requested model names.
type ModelCatalogRepository interface {
	ListDistinctRequestedModels(context.Context) ([]string, error)
}

type Repository interface {
	IndexWriter
	List(context.Context, FileFilter) (FilePage, error)
	GetByID(context.Context, int64) (FileIndex, error)
	Summary(context.Context, FileFilter) (FileSummary, error)
	Tree(context.Context, FileFilter) ([]TreeEntry, error)
	Nodes(context.Context, FileFilter) ([]NodeSummary, error)
	ListAfterID(context.Context, FileFilter, int64, int64, int) ([]FileIndex, error)
	DeleteByIDs(context.Context, []int64) error
}

type RecordStreamResult struct {
	Size   int64
	SHA256 string
}

func ValidateRecordStream(ctx context.Context, reader io.Reader, index FileIndex, sink io.Writer) (RecordStreamResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if reader == nil || sink == nil {
		return RecordStreamResult{}, fmt.Errorf("%w: stream reader and sink are required", ErrRecordIntegrity)
	}

	source := newRecordStreamSource(ctx, reader, sink)
	parser := jsonStreamParser{source: source, expectedRequestID: index.RequestID}
	if err := parser.parse(); err != nil {
		if errors.Is(err, errInvalidStreamJSON) {
			return RecordStreamResult{}, fmt.Errorf("%w: invalid json: %v", ErrRecordIntegrity, err)
		}
		return RecordStreamResult{}, fmt.Errorf("%w: stream validation failed: %w", ErrRecordIntegrity, err)
	}

	result := RecordStreamResult{Size: source.size, SHA256: hex.EncodeToString(source.digest.Sum(nil))}
	if index.FileSize > 0 && result.Size != index.FileSize {
		return RecordStreamResult{}, fmt.Errorf("%w: file size mismatch", ErrRecordIntegrity)
	}
	if index.SHA256 != "" && !strings.EqualFold(result.SHA256, index.SHA256) {
		return RecordStreamResult{}, fmt.Errorf("%w: sha256 mismatch", ErrRecordIntegrity)
	}
	if !parser.schemaVersionValid {
		return RecordStreamResult{}, fmt.Errorf("%w: unsupported schema version", ErrRecordIntegrity)
	}
	if !parser.requestIDValid {
		return RecordStreamResult{}, fmt.Errorf("%w: request id mismatch", ErrRecordIntegrity)
	}
	return result, nil
}

const (
	recordStreamBufferSize = 32 * 1024
	// The top-level JSON object counts as depth 1. This keeps validation
	// recursion bounded without rejecting practical request audit records.
	maxJSONNestingDepth = 256
)

var errInvalidStreamJSON = errors.New("invalid streaming json")

type recordStreamSource struct {
	ctx        context.Context
	reader     io.Reader
	sink       io.Writer
	digest     hash.Hash
	buffer     [recordStreamBufferSize]byte
	offset     int
	buffered   int
	size       int64
	pendingErr error
}

func newRecordStreamSource(ctx context.Context, reader io.Reader, sink io.Writer) *recordStreamSource {
	return &recordStreamSource{ctx: ctx, reader: reader, sink: sink, digest: sha256.New()}
}

func (s *recordStreamSource) readByte() (byte, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	if s.offset >= s.buffered {
		if err := s.fill(); err != nil {
			return 0, err
		}
	}
	value := s.buffer[s.offset]
	s.offset++
	return value, nil
}

func (s *recordStreamSource) fill() error {
	if s.pendingErr != nil {
		err := s.pendingErr
		s.pendingErr = nil
		return err
	}

	for emptyReads := 0; ; emptyReads++ {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if emptyReads >= 100 {
			return io.ErrNoProgress
		}

		n, readErr := s.reader.Read(s.buffer[:])
		if n < 0 || n > len(s.buffer) {
			return fmt.Errorf("invalid reader count %d", n)
		}
		if n == 0 {
			if readErr != nil {
				return readErr
			}
			continue
		}

		written, writeErr := s.sink.Write(s.buffer[:n])
		if writeErr == nil && written != n {
			writeErr = io.ErrShortWrite
		}
		if writeErr != nil {
			return writeErr
		}
		if _, err := s.digest.Write(s.buffer[:n]); err != nil {
			return err
		}
		s.size += int64(n)
		s.offset = 0
		s.buffered = n
		s.pendingErr = readErr
		return nil
	}
}

type jsonStreamParser struct {
	source             *recordStreamSource
	expectedRequestID  string
	hasUnread          bool
	unread             byte
	schemaVersionValid bool
	requestIDValid     bool
}

func (p *jsonStreamParser) parse() error {
	first, err := p.nextNonWhitespace()
	if err != nil {
		return p.unexpectedReadError(err, "expected top-level object")
	}
	if first != '{' {
		return p.syntaxError("top-level value must be an object")
	}
	if err := p.parseObject(true, 1); err != nil {
		return err
	}

	for {
		value, err := p.readByte()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !isJSONWhitespace(value) {
			return p.syntaxError("non-whitespace data after top-level object")
		}
	}
}

type capturedTopLevelKey uint8

const (
	topLevelKeyOther capturedTopLevelKey = iota
	topLevelKeySchemaVersion
	topLevelKeyRequestID
)

func (p *jsonStreamParser) parseObject(topLevel bool, depth int) error {
	if depth > maxJSONNestingDepth {
		return p.syntaxError("maximum nesting depth exceeded")
	}

	next, err := p.nextNonWhitespace()
	if err != nil {
		return p.unexpectedReadError(err, "unterminated object")
	}
	if next == '}' {
		return nil
	}
	p.unreadByte(next)

	for {
		openingQuote, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "unterminated object")
		}
		if openingQuote != '"' {
			return p.syntaxError("object key must be a string")
		}

		key := topLevelKeyOther
		if topLevel {
			matcher := newTopLevelKeyMatcher()
			if err := p.parseString(matcher.write); err != nil {
				return err
			}
			key = matcher.key()
		} else if err := p.parseString(nil); err != nil {
			return err
		}

		colon, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "missing object value")
		}
		if colon != ':' {
			return p.syntaxError("missing colon after object key")
		}
		if err := p.parseObjectValue(key, depth); err != nil {
			return err
		}

		delimiter, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "unterminated object")
		}
		switch delimiter {
		case '}':
			return nil
		case ',':
			continue
		default:
			return p.syntaxError("expected comma or object terminator")
		}
	}
}

func (p *jsonStreamParser) parseObjectValue(key capturedTopLevelKey, depth int) error {
	switch key {
	case topLevelKeySchemaVersion:
		first, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "missing schema_version value")
		}
		if first == '-' || isJSONDigit(first) {
			matcher := newExactByteMatcher("2")
			if err := p.parseNumber(first, matcher.writeByte); err != nil {
				return err
			}
			p.schemaVersionValid = matcher.matched()
			return nil
		}
		p.unreadByte(first)
		p.schemaVersionValid = false
		return p.parseValue(depth)
	case topLevelKeyRequestID:
		first, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "missing request_id value")
		}
		if first == '"' {
			matcher := newRequestIDMatcher(p.expectedRequestID)
			if err := p.parseString(matcher.write); err != nil {
				return err
			}
			p.requestIDValid = matcher.matched()
			return nil
		}
		p.unreadByte(first)
		p.requestIDValid = false
		return p.parseValue(depth)
	default:
		return p.parseValue(depth)
	}
}

func (p *jsonStreamParser) parseArray(depth int) error {
	if depth > maxJSONNestingDepth {
		return p.syntaxError("maximum nesting depth exceeded")
	}

	next, err := p.nextNonWhitespace()
	if err != nil {
		return p.unexpectedReadError(err, "unterminated array")
	}
	if next == ']' {
		return nil
	}
	p.unreadByte(next)

	for {
		if err := p.parseValue(depth); err != nil {
			return err
		}
		delimiter, err := p.nextNonWhitespace()
		if err != nil {
			return p.unexpectedReadError(err, "unterminated array")
		}
		switch delimiter {
		case ']':
			return nil
		case ',':
			continue
		default:
			return p.syntaxError("expected comma or array terminator")
		}
	}
}

func (p *jsonStreamParser) parseValue(depth int) error {
	first, err := p.nextNonWhitespace()
	if err != nil {
		return p.unexpectedReadError(err, "expected json value")
	}
	switch {
	case first == '{':
		return p.parseObject(false, depth+1)
	case first == '[':
		return p.parseArray(depth + 1)
	case first == '"':
		return p.parseString(nil)
	case first == 't':
		return p.parseLiteral("true")
	case first == 'f':
		return p.parseLiteral("false")
	case first == 'n':
		return p.parseLiteral("null")
	case first == '-' || isJSONDigit(first):
		return p.parseNumber(first, nil)
	default:
		return p.syntaxError("invalid json value")
	}
}

func (p *jsonStreamParser) parseString(onDecoded func(byte)) error {
	for {
		value, err := p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "unterminated string")
		}
		switch {
		case value == '"':
			return nil
		case value == '\\':
			if err := p.parseStringEscape(onDecoded); err != nil {
				return err
			}
		case value < 0x20:
			return p.syntaxError("unescaped control character in string")
		case value < utf8.RuneSelf:
			if onDecoded != nil {
				onDecoded(value)
			}
		default:
			if err := p.parseUTF8Sequence(value, onDecoded); err != nil {
				return err
			}
		}
	}
}

func (p *jsonStreamParser) parseStringEscape(onDecoded func(byte)) error {
	escape, err := p.readByte()
	if err != nil {
		return p.unexpectedReadError(err, "unterminated string escape")
	}
	decoded := byte(0)
	switch escape {
	case '"', '\\', '/':
		decoded = escape
	case 'b':
		decoded = '\b'
	case 'f':
		decoded = '\f'
	case 'n':
		decoded = '\n'
	case 'r':
		decoded = '\r'
	case 't':
		decoded = '\t'
	case 'u':
		codeUnit, err := p.parseHexCodeUnit()
		if err != nil {
			return err
		}
		codePoint := rune(codeUnit)
		if codeUnit >= 0xD800 && codeUnit <= 0xDBFF {
			separator, err := p.readByte()
			if err != nil {
				return p.unexpectedReadError(err, "unterminated unicode surrogate pair")
			}
			marker, err := p.readByte()
			if err != nil {
				return p.unexpectedReadError(err, "unterminated unicode surrogate pair")
			}
			if separator != '\\' || marker != 'u' {
				return p.syntaxError("invalid unicode surrogate pair")
			}
			low, err := p.parseHexCodeUnit()
			if err != nil {
				return err
			}
			if low < 0xDC00 || low > 0xDFFF {
				return p.syntaxError("invalid unicode surrogate pair")
			}
			codePoint = 0x10000 + (rune(codeUnit)-0xD800)*0x400 + rune(low) - 0xDC00
		} else if codeUnit >= 0xDC00 && codeUnit <= 0xDFFF {
			return p.syntaxError("unpaired low unicode surrogate")
		}
		if onDecoded != nil {
			var encoded [utf8.UTFMax]byte
			width := utf8.EncodeRune(encoded[:], codePoint)
			for _, value := range encoded[:width] {
				onDecoded(value)
			}
		}
		return nil
	default:
		return p.syntaxError("invalid string escape")
	}

	if onDecoded != nil {
		onDecoded(decoded)
	}
	return nil
}

func (p *jsonStreamParser) parseHexCodeUnit() (uint16, error) {
	var value uint16
	for range 4 {
		digit, err := p.readByte()
		if err != nil {
			return 0, p.unexpectedReadError(err, "unterminated unicode escape")
		}
		nibble, ok := jsonHexNibble(digit)
		if !ok {
			return 0, p.syntaxError("invalid unicode escape")
		}
		value = value<<4 | uint16(nibble)
	}
	return value, nil
}

func (p *jsonStreamParser) parseUTF8Sequence(first byte, onDecoded func(byte)) error {
	width := 0
	switch {
	case first >= 0xC2 && first <= 0xDF:
		width = 2
	case first >= 0xE0 && first <= 0xEF:
		width = 3
	case first >= 0xF0 && first <= 0xF4:
		width = 4
	default:
		return p.syntaxError("invalid utf-8 in string")
	}

	encoded := [utf8.UTFMax]byte{first}
	for index := 1; index < width; index++ {
		value, err := p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "unterminated utf-8 sequence")
		}
		encoded[index] = value
	}
	if !utf8.Valid(encoded[:width]) {
		return p.syntaxError("invalid utf-8 in string")
	}
	if onDecoded != nil {
		for _, value := range encoded[:width] {
			onDecoded(value)
		}
	}
	return nil
}

func (p *jsonStreamParser) parseNumber(first byte, onByte func(byte)) error {
	emit := func(value byte) {
		if onByte != nil {
			onByte(value)
		}
	}

	current := first
	if current == '-' {
		emit(current)
		var err error
		current, err = p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "incomplete number")
		}
	}

	var next byte
	hasNext := false
	switch {
	case current == '0':
		emit(current)
		value, err := p.readByte()
		if err == nil {
			next, hasNext = value, true
		} else if !errors.Is(err, io.EOF) {
			return err
		}
		if hasNext && isJSONDigit(next) {
			return p.syntaxError("leading zero in number")
		}
	case current >= '1' && current <= '9':
		emit(current)
		for {
			value, err := p.readByte()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			if !isJSONDigit(value) {
				next, hasNext = value, true
				break
			}
			emit(value)
		}
	default:
		return p.syntaxError("invalid number")
	}

	if hasNext && next == '.' {
		emit(next)
		value, err := p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "incomplete number fraction")
		}
		if !isJSONDigit(value) {
			return p.syntaxError("invalid number fraction")
		}
		emit(value)
		hasNext = false
		for {
			value, err = p.readByte()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			if !isJSONDigit(value) {
				next, hasNext = value, true
				break
			}
			emit(value)
		}
	}

	if hasNext && (next == 'e' || next == 'E') {
		emit(next)
		value, err := p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "incomplete number exponent")
		}
		if value == '+' || value == '-' {
			emit(value)
			value, err = p.readByte()
			if err != nil {
				return p.unexpectedReadError(err, "incomplete number exponent")
			}
		}
		if !isJSONDigit(value) {
			return p.syntaxError("invalid number exponent")
		}
		emit(value)
		hasNext = false
		for {
			value, err = p.readByte()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			if !isJSONDigit(value) {
				next, hasNext = value, true
				break
			}
			emit(value)
		}
	}

	if hasNext {
		if !isJSONValueDelimiter(next) {
			return p.syntaxError("invalid character after number")
		}
		p.unreadByte(next)
	}
	return nil
}

func (p *jsonStreamParser) parseLiteral(literal string) error {
	for index := 1; index < len(literal); index++ {
		value, err := p.readByte()
		if err != nil {
			return p.unexpectedReadError(err, "incomplete literal")
		}
		if value != literal[index] {
			return p.syntaxError("invalid literal")
		}
	}

	next, err := p.readByte()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	if !isJSONValueDelimiter(next) {
		return p.syntaxError("invalid character after literal")
	}
	p.unreadByte(next)
	return nil
}

func (p *jsonStreamParser) nextNonWhitespace() (byte, error) {
	for {
		value, err := p.readByte()
		if err != nil {
			return 0, err
		}
		if !isJSONWhitespace(value) {
			return value, nil
		}
	}
}

func (p *jsonStreamParser) readByte() (byte, error) {
	if p.hasUnread {
		p.hasUnread = false
		return p.unread, nil
	}
	return p.source.readByte()
}

func (p *jsonStreamParser) unreadByte(value byte) {
	p.hasUnread = true
	p.unread = value
}

func (p *jsonStreamParser) unexpectedReadError(err error, message string) error {
	if errors.Is(err, io.EOF) {
		return p.syntaxError(message)
	}
	return err
}

func (p *jsonStreamParser) syntaxError(message string) error {
	return fmt.Errorf("%w: %s", errInvalidStreamJSON, message)
}

type topLevelKeyMatcher struct {
	schemaMatcher  exactByteMatcher
	requestMatcher exactByteMatcher
}

func newTopLevelKeyMatcher() *topLevelKeyMatcher {
	return &topLevelKeyMatcher{
		schemaMatcher:  newExactByteMatcher("schema_version"),
		requestMatcher: newExactByteMatcher("request_id"),
	}
}

func (m *topLevelKeyMatcher) write(value byte) {
	if m.schemaMatcher.valid {
		m.schemaMatcher.writeByte(value)
	}
	if m.requestMatcher.valid {
		m.requestMatcher.writeByte(value)
	}
}

func (m *topLevelKeyMatcher) key() capturedTopLevelKey {
	switch {
	case m.schemaMatcher.matched():
		return topLevelKeySchemaVersion
	case m.requestMatcher.matched():
		return topLevelKeyRequestID
	default:
		return topLevelKeyOther
	}
}

type requestIDMatcher struct {
	expected exactByteMatcher
	nonEmpty bool
	matchAny bool
}

func newRequestIDMatcher(expected string) *requestIDMatcher {
	return &requestIDMatcher{expected: newExactByteMatcher(expected), matchAny: expected == ""}
}

func (m *requestIDMatcher) write(value byte) {
	m.nonEmpty = true
	if !m.matchAny && m.expected.valid {
		m.expected.writeByte(value)
	}
}

func (m *requestIDMatcher) matched() bool {
	return m.nonEmpty && (m.matchAny || m.expected.matched())
}

type exactByteMatcher struct {
	expected string
	position int
	valid    bool
}

func newExactByteMatcher(expected string) exactByteMatcher {
	return exactByteMatcher{expected: expected, valid: true}
}

func (m *exactByteMatcher) writeByte(value byte) {
	if !m.valid {
		return
	}
	if m.position >= len(m.expected) || m.expected[m.position] != value {
		m.valid = false
		return
	}
	m.position++
}

func (m *exactByteMatcher) matched() bool {
	return m.valid && m.position == len(m.expected)
}

func isJSONWhitespace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\r' || value == '\n'
}

func isJSONDigit(value byte) bool {
	return value >= '0' && value <= '9'
}

func isJSONValueDelimiter(value byte) bool {
	return isJSONWhitespace(value) || value == ',' || value == ']' || value == '}'
}

func jsonHexNibble(value byte) (byte, bool) {
	switch {
	case value >= '0' && value <= '9':
		return value - '0', true
	case value >= 'a' && value <= 'f':
		return value - 'a' + 10, true
	case value >= 'A' && value <= 'F':
		return value - 'A' + 10, true
	default:
		return 0, false
	}
}

func ValidateRecordFile(payload []byte, index FileIndex) (RecordV2, error) {
	if index.FileSize > 0 && int64(len(payload)) != index.FileSize {
		return RecordV2{}, fmt.Errorf("%w: file size mismatch", ErrRecordIntegrity)
	}
	if index.SHA256 != "" {
		digest := sha256.Sum256(payload)
		if !strings.EqualFold(hex.EncodeToString(digest[:]), index.SHA256) {
			return RecordV2{}, fmt.Errorf("%w: sha256 mismatch", ErrRecordIntegrity)
		}
	}
	var record RecordV2
	if err := json.Unmarshal(payload, &record); err != nil {
		return RecordV2{}, fmt.Errorf("%w: invalid json: %v", ErrRecordIntegrity, err)
	}
	if record.SchemaVersion != RecordSchemaVersionV2 {
		return RecordV2{}, fmt.Errorf("%w: unsupported schema version", ErrRecordIntegrity)
	}
	if record.RequestID == "" || (index.RequestID != "" && record.RequestID != index.RequestID) {
		return RecordV2{}, fmt.Errorf("%w: request id mismatch", ErrRecordIntegrity)
	}
	return record, nil
}

func ValidateRelativeFilePath(path string) error {
	if strings.TrimSpace(path) == "" || strings.Contains(path, "\\") {
		return ErrUnsafeFilePath
	}
	clean := filepath.Clean(filepath.FromSlash(path))
	if clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return ErrUnsafeFilePath
	}
	return nil
}
