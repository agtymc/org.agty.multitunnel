package logging

import (
	"context"
	"io"
	"os"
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
	if len(first.Entries) != 1 || first.Entries[0].Message != "first" || first.Cursor == "" {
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
	if err != nil || len(first.Entries) != 0 {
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
