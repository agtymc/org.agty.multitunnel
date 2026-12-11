package logging

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCursorFollowsRotatedAndNewLog(t *testing.T) {
	settings, err := (Config{Level: "debug"}).Resolve(t.TempDir(), "server")
	if err != nil {
		t.Fatal(err)
	}
	settings.MaxBytes, settings.MaxBackups = 150, 2
	logger, sink, err := open(settings, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	read := func(query Query) Page {
		t.Helper()
		page, err := ReadPage(context.Background(), settings.Path, query)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	logger.Info("first", "token", "excluded")
	first := read(Query{Limit: 1})
	if len(first.Entries) != 1 || first.Entries[0].Message != "first" || first.Cursor == "" || !first.AtTail {
		t.Fatalf("first page: %+v", first)
	}
	logger.Warn("second after rotation")
	second := read(Query{Cursor: first.Cursor})
	if len(second.Entries) != 1 || second.Entries[0].Message != "second after rotation" || second.Gap {
		t.Fatalf("cursor after rotation: %+v", second)
	}
	logger.Warn("third")
	logger.Debug("fourth")
	filtered := read(Query{Since: time.Unix(1, 0), Level: "warn"})
	if len(filtered.Entries) != 2 || filtered.Entries[0].Message != "second after rotation" || filtered.Entries[1].Message != "third" {
		t.Fatalf("filtered retained logs: %+v", filtered)
	}
	if !read(Query{Cursor: first.Cursor}).Gap {
		t.Fatal("the expired cursor should be reported as a gap")
	}
}

func TestCursorDoesNotConsumeAnIncompleteLine(t *testing.T) {
	settings, err := (Config{File: "client.log"}).Resolve(t.TempDir(), "client")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settings.Path, []byte(`{"time":"2025-01-02T03:04:05Z","level":"INFO","msg":"par`), 0o600); err != nil {
		t.Fatal(err)
	}
	first, err := ReadPage(context.Background(), settings.Path, Query{})
	if err != nil || len(first.Entries) != 0 || !first.AtTail {
		t.Fatalf("partial line returned: %+v, %v", first, err)
	}
	file, err := os.OpenFile(settings.Path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(file, "tial\"}\n")
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	second, err := ReadPage(context.Background(), settings.Path, Query{Cursor: first.Cursor})
	if err != nil || len(second.Entries) != 1 || second.Entries[0].Message != "partial" {
		t.Fatalf("completed line skipped: %+v, %v", second, err)
	}
}

func TestEmptyPageBeforeMatchingRecordIsNotTail(t *testing.T) {
	settings, err := (Config{}).Resolve(t.TempDir(), "client")
	if err != nil {
		t.Fatal(err)
	}
	// The first scan exhausts its byte budget on filtered entries.
	old := []byte("{\"time\":\"2020-01-01T00:00:00Z\",\"level\":\"INFO\"}\n")
	data := bytes.Repeat(old, scanLimit/len(old)+2)
	data = append(data, []byte("{\"time\":\"2025-01-01T00:00:00Z\",\"level\":\"WARN\",\"msg\":\"found\"}\n")...)
	if err := os.MkdirAll(filepath.Dir(settings.Path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settings.Path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	q := Query{Since: time.Unix(1, 0), Level: "warn", Limit: 1}
	first, err := ReadPage(context.Background(), settings.Path, q)
	if err != nil || first.AtTail || first.Cursor == "" || len(first.Entries) != 0 {
		t.Fatalf("intermediate page: %+v, %v", first, err)
	}
	q.Cursor = first.Cursor
	last, err := ReadPage(context.Background(), settings.Path, q)
	if err != nil || !last.AtTail || len(last.Entries) != 1 || last.Entries[0].Message != "found" {
		t.Fatalf("last page: %+v, %v", last, err)
	}
}
