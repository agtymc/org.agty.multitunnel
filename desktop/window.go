package main

import (
	"context"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

type desktop struct {
	api            diagnosticsClient
	refresh        time.Duration
	dispatch       func(func())
	ctx            context.Context
	close          context.CancelFunc
	client, server *statePanel
	journal        *journalPanel
	quality        *qualityPanel
	tabs           *container.AppTabs
}

func newDesktop(api diagnosticsClient, refresh time.Duration, dispatch func(func())) *desktop {
	ctx, cancel := context.WithCancel(context.Background())
	d := &desktop{api: api, refresh: refresh, dispatch: dispatch, ctx: ctx, close: cancel}
	d.client = newStatePanel("client", "Локальный клиент")
	d.server = newStatePanel("server", "Удаленный сервер")
	d.journal = newJournalPanel(ctx, api, dispatch)
	d.quality = newQualityPanel(ctx, api, dispatch)

	state := container.NewGridWithColumns(2, d.client.content(), d.server.content())
	refreshButton := widget.NewButton("Обновить состояние", d.refreshState)
	stateTab := container.NewTabItem("Состояние", container.NewBorder(nil, container.NewHBox(refreshButton), nil, nil, state))
	journalTab := container.NewTabItem("Журналы", d.journal.content())
	d.tabs = container.NewAppTabs(stateTab, journalTab, container.NewTabItem("Проверки", d.quality.content()))
	d.tabs.OnSelected = func(tab *container.TabItem) {
		if tab == journalTab {
			d.journal.refresh()
		} else {
			d.journal.stopScan()
		}
	}
	return d
}

func (d *desktop) content() fyne.CanvasObject {
	return container.NewPadded(d.tabs)
}

func (d *desktop) start() {
	go func() {
		ticker := time.NewTicker(d.refresh)
		defer ticker.Stop()
		for {
			d.dispatch(func() {
				if d.ctx.Err() == nil {
					d.refreshState()
					if d.tabs.SelectedIndex() == 1 {
						d.journal.refresh()
					}
				}
			})
			select {
			case <-d.ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (d *desktop) refreshState() {
	d.client.refresh(d.ctx, d.api, d.dispatch)
	d.server.refresh(d.ctx, d.api, d.dispatch)
}

func bodyLabel(text string) *widget.Label {
	label := widget.NewLabel(text)
	label.Wrapping = fyne.TextWrapWord
	return label
}

func heading(text string) *widget.Label {
	return widget.NewLabelWithStyle(text, fyne.TextAlignLeading, fyne.TextStyle{Bold: true})
}

func newSelect(options []string, selected int, placeholder string) *widget.Select {
	// Fyne 2.8.3 looks up its default placeholder during NewSelect, even when a value is preselected.
	control := &widget.Select{Options: options, Selected: options[selected], PlaceHolder: placeholder}
	control.ExtendBaseWidget(control)
	return control
}
