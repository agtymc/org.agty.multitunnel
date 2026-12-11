package logging

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"syscall"
	"time"
)

const (
	maxLogEntries = 200
	scanLimit     = 256 * 1024
	maxLogLine    = 16 * 1024
	recentBytes   = 32 * 1024
)

var ErrLogQuery = errors.New("invalid log query")

type Query struct {
	Level  string    `json:"level,omitempty"`
	Since  time.Time `json:"since,omitempty"`
	Limit  int       `json:"limit,omitempty"`
	Cursor string    `json:"cursor,omitempty"`
}

// Entry deliberately exposes the operational fields used by the desktop view.
type Entry struct {
	Time      time.Time       `json:"time"`
	Level     string          `json:"level"`
	Component string          `json:"component"`
	Message   string          `json:"msg"`
	Error     string          `json:"error,omitempty"`
	Tunnel    json.RawMessage `json:"tunnel,omitempty"`
	Stream    uint32          `json:"stream,omitempty"`
	ProxyID   string          `json:"proxy_id,omitempty"`
	Status    json.RawMessage `json:"status,omitempty"`
}

type Page struct {
	Entries []Entry `json:"entries"`
	Cursor  string  `json:"cursor,omitempty"`
	Gap     bool    `json:"gap,omitempty"`
	AtTail  bool    `json:"at_tail,omitempty"`
}

type logPosition struct {
	dev, ino uint64
	offset   int64
	skip     bool
}

func (pos logPosition) encode() string {
	var data [25]byte
	binary.BigEndian.PutUint64(data[:8], pos.dev)
	binary.BigEndian.PutUint64(data[8:16], pos.ino)
	binary.BigEndian.PutUint64(data[16:24], uint64(pos.offset))
	if pos.skip {
		data[24] = 1
	}
	return base64.RawURLEncoding.EncodeToString(data[:])
}

func decodePosition(value string) (logPosition, error) {
	if len(value) != base64.RawURLEncoding.EncodedLen(25) {
		return logPosition{}, fmt.Errorf("%w: malformed cursor", ErrLogQuery)
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(data) != 25 || data[24] > 1 || data[16]&0x80 != 0 {
		return logPosition{}, fmt.Errorf("%w: malformed cursor", ErrLogQuery)
	}
	return logPosition{dev: binary.BigEndian.Uint64(data[:8]), ino: binary.BigEndian.Uint64(data[8:16]), offset: int64(binary.BigEndian.Uint64(data[16:24])), skip: data[24] == 1}, nil
}

type logSegment struct {
	path string
	pos  logPosition
	size int64
}

func logSegments(path string) ([]logSegment, error) {
	history, err := archives(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	paths := make([]string, 0, len(history)+1)
	for i := len(history) - 1; i >= 0; i-- {
		paths = append(paths, history[i].path)
	}
	paths = append(paths, path)
	segments := make([]logSegment, 0, len(paths))
	for _, candidate := range paths {
		info, err := os.Lstat(candidate)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		stat := info.Sys().(*syscall.Stat_t)
		segments = append(segments, logSegment{path: candidate, pos: logPosition{dev: uint64(stat.Dev), ino: stat.Ino}, size: info.Size()})
	}
	return segments, nil
}

func ReadPage(ctx context.Context, path string, query Query) (Page, error) {
	level := slog.LevelDebug
	if query.Level != "" {
		switch strings.ToLower(query.Level) {
		case "debug", "info", "warn", "error":
			_ = level.UnmarshalText([]byte(query.Level))
		default:
			return Page{}, fmt.Errorf("%w: level must be debug, info, warn or error", ErrLogQuery)
		}
	}
	if query.Limit < 0 || query.Limit > maxLogEntries {
		return Page{}, fmt.Errorf("%w: limit must be in 1–%d", ErrLogQuery, maxLogEntries)
	}
	if query.Limit == 0 {
		query.Limit = maxLogEntries
	}
	var pos logPosition
	if query.Cursor != "" {
		var err error
		pos, err = decodePosition(query.Cursor)
		if err != nil {
			return Page{}, err
		}
	}
	page := Page{Entries: make([]Entry, 0, query.Limit)}
	for attempt := 0; attempt < 2; attempt++ {
		segments, err := logSegments(path)
		if err != nil {
			return Page{}, err
		}
		start := 0
		if query.Cursor != "" {
			start = findSegment(segments, pos)
			if start < 0 {
				if attempt == 0 {
					continue // Rotation may have happened while collecting the names.
				}
				page.Gap, start = true, 0
			}
		} else if query.Since.IsZero() && len(segments) > 0 {
			start = len(segments) - 1
			pos = segments[start].pos
			pos.offset = max(0, segments[start].size-recentBytes)
			pos.skip = pos.offset > 0
		}
		var budget = scanLimit
		for i := start; i < len(segments); i++ {
			segment := segments[i]
			if i != start || segment.pos.ino != pos.ino || segment.pos.dev != pos.dev {
				pos = segment.pos
			}
			var err error
			pos, err = readSegment(ctx, segment, pos, &page, query, level, &budget)
			if errors.Is(err, errSegmentChanged) && len(page.Entries) == 0 && attempt == 0 {
				break
			}
			if err != nil && !errors.Is(err, errSegmentChanged) {
				return Page{}, err
			}
			if err == nil {
				page.Cursor = pos.encode()
				if i+1 == len(segments) {
					// A partial final line also counts as the tail for this poll.
					page.AtTail = pos.offset >= segment.size || (budget > 0 && len(page.Entries) < query.Limit)
				}
			}
			if budget <= 0 || len(page.Entries) >= query.Limit || i+1 == len(segments) {
				return page, nil
			}
		}
		if len(segments) == 0 {
			page.AtTail = true
			return page, nil
		}
	}
	return page, nil
}

func findSegment(segments []logSegment, pos logPosition) int {
	for i, segment := range segments {
		if pos.ino == segment.pos.ino && pos.dev == segment.pos.dev && pos.offset <= segment.size {
			return i
		}
	}
	return -1
}

var errSegmentChanged = errors.New("log segment rotated during read")

func readSegment(ctx context.Context, segment logSegment, pos logPosition, page *Page, query Query, level slog.Level, budget *int) (logPosition, error) {
	file, err := os.OpenFile(segment.path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return pos, errSegmentChanged
	}
	if err != nil {
		return pos, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return pos, err
	}
	stat := info.Sys().(*syscall.Stat_t)
	if !info.Mode().IsRegular() || uint64(stat.Dev) != pos.dev || stat.Ino != pos.ino || pos.offset > info.Size() {
		return pos, errSegmentChanged
	}
	if _, err := file.Seek(pos.offset, io.SeekStart); err != nil {
		return pos, err
	}
	reader := bufio.NewReaderSize(io.LimitReader(file, info.Size()-pos.offset), maxLogLine)
	for len(page.Entries) < query.Limit && *budget > 0 {
		if err := ctx.Err(); err != nil {
			return pos, err
		}
		line, err := reader.ReadSlice('\n')
		if err == io.EOF { // Leave an incomplete final record for the next poll.
			return pos, nil
		}
		if err != nil && err != bufio.ErrBufferFull {
			return pos, err
		}
		pos.offset += int64(len(line))
		*budget -= len(line)
		if err == bufio.ErrBufferFull {
			pos.skip = true
			continue
		}
		if pos.skip {
			pos.skip = false
			continue
		}
		var entry Entry
		var actual slog.Level
		if json.Unmarshal(line, &entry) == nil && !entry.Time.Before(query.Since) && actual.UnmarshalText([]byte(entry.Level)) == nil && actual >= level {
			page.Entries = append(page.Entries, entry)
		}
	}
	return pos, nil
}
