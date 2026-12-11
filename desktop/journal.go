package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"

	"org.agty.multitunnel/internal/logging"
)

const journalCapacity = 300
const selectJournalEntry = "Выберите запись"

type journalPanel struct {
	dispatch            func(func())
	ctx                 context.Context
	api                 diagnosticsClient
	source, level, when *widget.Select
	status, detail      *widget.Label
	rows                *widget.List
	entries             []logging.Entry
	cursor              string
	cancel              context.CancelFunc
	gap                 bool
}

func newJournalPanel(ctx context.Context, api diagnosticsClient, dispatch func(func())) *journalPanel {
	p := &journalPanel{
		ctx: ctx, api: api, dispatch: dispatch,
		source: newSelect([]string{"Клиент", "Удаленный сервер"}, 0, "Выберите источник"),
		level:  newSelect([]string{"Все уровни", "DEBUG", "INFO", "WARN", "ERROR"}, 0, "Выберите уровень"),
		when:   newSelect([]string{"Последние записи", "Последний час", "Последние сутки"}, 0, "Выберите период"),
		status: bodyLabel(""), detail: bodyLabel(selectJournalEntry),
	}
	p.rows = widget.NewList(
		func() int { return len(p.entries) },
		func() fyne.CanvasObject {
			label := widget.NewLabel("")
			label.Truncation = fyne.TextTruncateEllipsis
			return label
		},
		func(id widget.ListItemID, object fyne.CanvasObject) {
			entry := p.entries[id]
			object.(*widget.Label).SetText(fmt.Sprintf("%s  %s  %s", timestamp(entry.Time), entry.Level, entry.Message))
		},
	)
	p.rows.OnSelected = func(id widget.ListItemID) { p.detail.SetText(entryDetails(p.entries[id])) }
	p.rows.OnUnselected = func(widget.ListItemID) { p.detail.SetText(selectJournalEntry) }
	p.source.OnChanged = func(string) { p.reset() }
	p.level.OnChanged = p.source.OnChanged
	p.when.OnChanged = p.source.OnChanged
	return p
}

func (p *journalPanel) content() fyne.CanvasObject {
	refresh := widget.NewButton("Обновить журнал", p.refresh)
	latest := widget.NewButton("К последней записи", p.rows.ScrollToBottom)
	top := container.NewVBox(container.NewHBox(p.source, widget.NewLabel("Уровень от"), p.level, p.when, refresh, latest), p.status)
	split := container.NewVSplit(p.rows, container.NewVScroll(p.detail))
	split.Offset = 0.75
	return container.NewBorder(top, nil, nil, nil, split)
}

func (p *journalPanel) stopScan() {
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
}

func (p *journalPanel) reset() {
	p.stopScan()
	p.entries = nil
	p.cursor = ""
	p.gap = false
	p.rows.UnselectAll()
	p.rows.Refresh()
	p.detail.SetText(selectJournalEntry)
	p.status.SetText("Загрузка…")
	p.refresh()
}

func (p *journalPanel) refresh() {
	if p.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(p.ctx)
	p.cancel = cancel
	side := "client"
	if p.source.SelectedIndex() == 1 {
		side = "server"
	}
	query := logging.Query{Cursor: p.cursor, Limit: 100}
	if p.level.SelectedIndex() > 0 {
		query.Level = p.level.Selected
	}
	switch p.when.SelectedIndex() {
	case 1:
		query.Since = time.Now().Add(-time.Hour)
	case 2:
		query.Since = time.Now().Add(-24 * time.Hour)
	}

	p.status.SetText("Загрузка…")
	go func() {
		defer cancel()
		for ctx.Err() == nil {
			page, err := p.api.logs(ctx, side, query)
			atTail := page.AtTail || page.Cursor == "" || page.Cursor == query.Cursor
			applied := make(chan struct{})
			p.dispatch(func() {
				defer close(applied)
				if ctx.Err() != nil {
					return
				}
				if err != nil || atTail {
					p.cancel = nil
				}
				if err != nil {
					p.status.SetText(unavailable(side, err))
					return
				}
				p.apply(query.Since, page, atTail)
			})
			// Limit queued UI work to one page, including during a filter change.
			select {
			case <-applied:
			case <-ctx.Done():
				return
			}
			if err != nil || atTail {
				return
			}
			query.Cursor = page.Cursor
		}
	}()
}

func (p *journalPanel) apply(since time.Time, page logging.Page, atTail bool) {
	p.cursor = page.Cursor
	p.gap = p.gap || page.Gap

	firstPage := len(p.entries) == 0
	rows := slices.DeleteFunc(p.entries, func(entry logging.Entry) bool {
		return entry.Time.Before(since)
	})
	rows = append(rows, page.Entries...)
	dropped := len(rows) > journalCapacity
	if dropped || len(rows) < len(p.entries)+len(page.Entries) {
		p.rows.UnselectAll()
	}
	if dropped {
		rows = slices.Delete(rows, 0, len(rows)-journalCapacity)
	}
	p.entries = rows
	p.rows.Refresh()
	if !atTail {
		p.status.SetText("Загрузка…")
	} else if len(p.entries) == 0 {
		p.status.SetText("Записей по выбранным фильтрам нет")
	} else {
		status := fmt.Sprintf("Записей в окне: %d", len(p.entries))
		if p.gap {
			status += " • часть прежнего журнала уже удалена"
		}
		p.status.SetText(status)
	}
	if firstPage && len(p.entries) > 0 {
		p.rows.ScrollToBottom()
	}
}

func entryDetails(entry logging.Entry) string {
	var result strings.Builder
	fmt.Fprintf(&result, "%s • %s • %s\n%s", timestamp(entry.Time), entry.Level, entry.Component, entry.Message)
	if entry.Error != "" {
		fmt.Fprintf(&result, "\n%s", entry.Error)
	}
	if len(entry.Tunnel) != 0 {
		fmt.Fprintf(&result, "\nТуннель: %s", entry.Tunnel)
	}
	if entry.Stream != 0 {
		fmt.Fprintf(&result, "\nПоток: %d", entry.Stream)
	}
	if entry.ProxyID != "" {
		fmt.Fprintf(&result, "\nВыход: %s", entry.ProxyID)
	}
	if len(entry.Status) != 0 {
		fmt.Fprintf(&result, "\nСтатус: %s", entry.Status)
	}
	return result.String()
}
