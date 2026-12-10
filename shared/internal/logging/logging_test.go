package logging

import (
	"bufio"
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestFileAndConsoleLevels(t *testing.T) {
	cases := []struct {
		level string
		want  []string
	}{
		{"debug", []string{"DEBUG", "INFO", "WARN", "ERROR"}},
		{"", []string{"INFO", "WARN", "ERROR"}},
		{"warn", []string{"WARN", "ERROR"}},
		{"error", []string{"ERROR"}},
	}
	for _, tc := range cases {
		t.Run(tc.level, func(t *testing.T) {
			base := t.TempDir()
			settings, err := (Config{Level: tc.level}).Resolve(base, "client")
			if err != nil {
				t.Fatal(err)
			}
			if settings.Path != filepath.Join(base, "logs", "client.log") {
				t.Fatal(settings.Path)
			}
			var console bytes.Buffer
			logger, sink, err := open(settings, &console)
			if err != nil {
				t.Fatal(err)
			}
			logger = logger.With(slog.Group("auth", "token", "sensitive-test-token"))
			logger.Debug("test debug")
			logger.Info("test info")
			logger.Warn("test warn")
			logger.Error("test error", "password", "sensitive-test-password")
			if err := sink.Close(); err != nil {
				t.Fatal(err)
			}
			file, err := os.ReadFile(settings.Path)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(file, []byte("sensitive-test-")) || bytes.Contains(console.Bytes(), []byte("sensitive-test-")) {
				t.Fatal("confidential attributes were logged")
			}
			var levels []string
			reader := bufio.NewScanner(bytes.NewReader(file))
			for reader.Scan() {
				var record struct {
					Level     string `json:"level"`
					Component string `json:"component"`
					Time      string `json:"time"`
				}
				if err := json.Unmarshal(reader.Bytes(), &record); err != nil {
					t.Fatal(err)
				}
				if record.Component != "client" || record.Time == "" || record.Time[len(record.Time)-1] != 'Z' {
					t.Fatalf("unexpected metadata: %+v", record)
				}
				levels = append(levels, record.Level)
			}
			if !reflect.DeepEqual(levels, tc.want) {
				t.Fatalf("levels = %v, want %v", levels, tc.want)
			}
		})
	}
}

func TestConsoleRemainsAvailableIfLogFileFails(t *testing.T) {
	settings, err := (Config{File: t.TempDir()}).Resolve(".", "server")
	if err != nil {
		t.Fatal(err)
	}
	var console bytes.Buffer
	logger, sink, err := open(settings, &console)
	if err == nil || sink != nil {
		t.Fatalf("open a directory as file: writer=%v, error=%v", sink, err)
	}
	logger.Error("log file unavailable")
	if !bytes.Contains(console.Bytes(), []byte("log file unavailable")) {
		t.Fatal("the console handler did not survive the file error")
	}
}

func TestLogWriterRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "journal.log")
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	settings, err := (Config{File: path}).Resolve(dir, "server")
	if err != nil {
		t.Fatal(err)
	}
	var console bytes.Buffer
	if _, sink, err := open(settings, &console); err == nil {
		_ = sink.Close()
		t.Fatal("journal writer followed a symlink")
	}
}

func TestConcurrentRotationKeepsRecentLogs(t *testing.T) {
	settings, err := (Config{Level: "debug"}).Resolve(t.TempDir(), "server")
	if err != nil {
		t.Fatal(err)
	}
	settings.MaxBytes, settings.MaxBackups = 512, 3
	var console bytes.Buffer
	logger, sink, err := open(settings, &console)
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	for i := 0; i < 10; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			for j := 0; j < 20; j++ {
				logger.Debug("concurrent message", "id", i*20+j, "token", "never-write-this")
			}
		}(i)
	}
	workers.Wait()
	logger.Error("final entry", "id", 200)
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	history, err := archives(settings.Path)
	if err != nil || len(history) != 3 {
		t.Fatalf("rotated files = %d, error = %v", len(history), err)
	}
	paths := []string{settings.Path}
	for _, file := range history {
		paths = append(paths, file.path)
	}
	ids := make(map[int]bool)
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(data)) > settings.MaxBytes || bytes.Contains(data, []byte("never-write-this")) {
			t.Fatalf("bad file contents or size: %s", path)
		}
		reader := bufio.NewScanner(bytes.NewReader(data))
		for reader.Scan() {
			var entry struct {
				ID int `json:"id"`
			}
			if err := json.Unmarshal(reader.Bytes(), &entry); err != nil || ids[entry.ID] {
				t.Fatalf("duplicate or corrupted entry: id=%d, error=%v", entry.ID, err)
			}
			ids[entry.ID] = true
		}
		if err := reader.Err(); err != nil {
			t.Fatal(err)
		}
	}
	if !ids[200] {
		t.Fatal("the last entry was lost")
	}
}

func TestCleanupExpiresOnlyOwnedArchives(t *testing.T) {
	dir := t.TempDir()
	settings, err := (Config{File: "server.log", MaxAgeDays: 1}).Resolve(dir, "server")
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().UTC().Add(-48 * time.Hour).Format(archiveTimeLayout)
	regular := settings.Path + ".rotated-" + old + "-1"
	unrelated := filepath.Join(dir, "other.log.rotated-"+old+"-2")
	for _, path := range []string{regular, unrelated} {
		if err := os.WriteFile(path, []byte("old\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	alias := settings.Path + ".rotated-" + old + "-3"
	if err := os.Symlink(unrelated, alias); err != nil {
		t.Fatal(err)
	}
	file, err := openFile(settings, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := os.Stat(regular); !os.IsNotExist(err) {
		t.Fatalf("expired file retained: %v", err)
	}
	if _, err := os.Stat(alias); err != nil {
		t.Fatalf("cleanup touched an unrelated symlink or file: %v", err)
	}
}
