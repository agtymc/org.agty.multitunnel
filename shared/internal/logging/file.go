package logging

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"syscall"
	"time"
)

const archiveTimeLayout = "20060102T150405.000000000Z"

var archiveSuffix = regexp.MustCompile(`^([0-9]{8}T[0-9]{6}\.[0-9]{9}Z)-[0-9]+$`)

type logFile struct {
	mu          sync.Mutex
	file        *os.File
	console     io.Writer
	settings    Settings
	size        int64
	lastCleanup time.Time
	lastError   time.Time
}

func openFile(settings Settings, console io.Writer) (*logFile, error) {
	if err := os.MkdirAll(filepath.Dir(settings.Path), 0o700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(settings.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("log path must be a regular file")
	}
	writer := &logFile{file: file, console: console, settings: settings, size: info.Size()}
	writer.cleanup(time.Now())
	return writer, nil
}

func (writer *logFile) Write(data []byte) (int, error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	now := time.Now()
	if writer.size > 0 && int64(len(data)) > writer.settings.MaxBytes-writer.size {
		if err := writer.rotate(now); err != nil {
			writer.report(now, err)
		} else {
			writer.cleanup(now)
		}
	} else if now.Sub(writer.lastCleanup) >= time.Minute {
		writer.cleanup(now)
	}
	n, err := writer.file.Write(data)
	writer.size += int64(n)
	if err != nil {
		writer.report(now, err)
	}
	return n, err
}

func (writer *logFile) rotate(now time.Time) error {
	path := writer.settings.Path
	dir, base := filepath.Dir(path), filepath.Base(path)
	next, err := os.CreateTemp(dir, "."+base+".next-")
	if err != nil {
		return err
	}
	defer os.Remove(next.Name())
	backup, err := os.CreateTemp(dir, base+".rotated-"+now.UTC().Format(archiveTimeLayout)+"-")
	if err != nil {
		_ = next.Close()
		return err
	}
	backupName := backup.Name()
	if err := backup.Close(); err != nil {
		_ = os.Remove(backupName)
		_ = next.Close()
		return err
	}
	if err := os.Rename(path, backupName); err != nil {
		_ = os.Remove(backupName)
		_ = next.Close()
		return err
	}
	if err := os.Rename(next.Name(), path); err != nil {
		_ = next.Close()
		return errors.Join(err, os.Rename(backupName, path))
	}
	previous := writer.file
	writer.file, writer.size = next, 0
	if err := previous.Close(); err != nil {
		writer.report(now, err)
	}
	return nil
}

type archive struct {
	path string
	when time.Time
}

// archives returns the component's own rotated files from newest to oldest.
func archives(path string) ([]archive, error) {
	dir, base := filepath.Dir(path), filepath.Base(path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	prefix := base + ".rotated-"
	var files []archive
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || len(name) <= len(prefix) || name[:len(prefix)] != prefix {
			continue
		}
		match := archiveSuffix.FindStringSubmatch(name[len(prefix):])
		if match == nil {
			continue
		}
		when, err := time.Parse(archiveTimeLayout, match[1])
		if err == nil {
			files = append(files, archive{path: filepath.Join(dir, name), when: when})
		}
	}
	slices.Reverse(files) // ReadDir sorts names and UTC timestamps lexicographically.
	return files, nil
}

func (writer *logFile) cleanup(now time.Time) {
	writer.lastCleanup = now
	files, err := archives(writer.settings.Path)
	if err != nil {
		writer.report(now, err)
		return
	}
	for i, file := range files {
		if i >= writer.settings.MaxBackups || now.Sub(file.when) >= writer.settings.MaxAge {
			if err := os.Remove(file.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				writer.report(now, err)
			}
		}
	}
}

func (writer *logFile) report(now time.Time, err error) {
	if now.Sub(writer.lastError) < time.Minute {
		return
	}
	writer.lastError = now
	fmt.Fprintf(writer.console, "log file: %v\n", err)
}

func (writer *logFile) Close() error {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	return writer.file.Close()
}
