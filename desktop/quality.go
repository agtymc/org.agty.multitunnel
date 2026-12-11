package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"

	"org.agty.multitunnel/internal/diagnostics"
)

var speedLabels = []string{"64 КиБ", "512 КиБ", "2 МиБ", "8 МиБ"}
var speedSizes = []int64{64 << 10, 512 << 10, 2 << 20, 8 << 20}

type qualityPanel struct {
	dispatch                 func(func())
	ctx                      context.Context
	api                      diagnosticsClient
	ping, speed, stop        *widget.Button
	size                     *widget.Select
	status, delay, bandwidth *widget.Label
	cancel                   context.CancelFunc
}

func newQualityPanel(ctx context.Context, api diagnosticsClient, dispatch func(func())) *qualityPanel {
	p := &qualityPanel{ctx: ctx, api: api, dispatch: dispatch,
		size:  newSelect(speedLabels, 1, "Выберите объём"),
		delay: bodyLabel("Замер не выполнялся"), bandwidth: bodyLabel("Замер не выполнялся"),
		status: bodyLabel(""),
	}
	p.ping = widget.NewButton("Измерить RTT", p.runPing)
	p.speed = widget.NewButton("Измерить скорость", p.runSpeed)
	p.stop = widget.NewButton("Отменить", func() {
		p.cancel()
		p.stop.Disable()
		p.status.SetText("Отмена…")
	})
	p.stop.Disable()
	return p
}

func (p *qualityPanel) content() fyne.CanvasObject {
	bar := container.NewVBox(
		bodyLabel("Маршрут клиент ↔ удаленный сервер через туннели MultiTunnel"),
		container.NewHBox(p.ping, p.speed, p.size, bodyLabel("в каждом направлении"), p.stop),
		p.status,
	)
	results := container.NewVBox(
		heading("Задержка по туннелям"), p.delay,
		widget.NewSeparator(),
		heading("Скорость передачи"), p.bandwidth,
	)
	return container.NewBorder(bar, nil, nil, nil, container.NewVScroll(results))
}

func (p *qualityPanel) runPing() {
	p.run("Замер RTT…", p.delay, func(ctx context.Context) (string, error) {
		report, err := p.api.ping(ctx)
		if err != nil {
			return "", err
		}
		return pingSummary(report), nil
	})
}

func (p *qualityPanel) runSpeed() {
	size := speedSizes[p.size.SelectedIndex()]
	p.run("Замер скорости…", p.bandwidth, func(ctx context.Context) (string, error) {
		report, err := p.api.speed(ctx, size)
		if err != nil {
			return "", err
		}
		return speedSummary(report), nil
	})
}

func (p *qualityPanel) run(progress string, target *widget.Label, measure func(context.Context) (string, error)) {
	if p.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(p.ctx)
	p.cancel = cancel
	p.ping.Disable()
	p.speed.Disable()
	p.size.Disable()
	p.stop.Enable()
	p.status.SetText(progress)
	go func() {
		result, err := measure(ctx)
		cancelled := ctx.Err() != nil
		cancel()
		p.dispatch(func() {
			if p.ctx.Err() != nil {
				return
			}
			p.cancel = nil
			p.ping.Enable()
			p.speed.Enable()
			p.size.Enable()
			p.stop.Disable()
			if cancelled {
				p.status.SetText("Проверка отменена")
				return
			}
			if err != nil {
				p.status.SetText(qualityError(err))
				return
			}
			target.SetText(result)
			p.status.SetText("Проверка завершена")
		})
	}()
}

func qualityError(err error) string {
	var response *apiError
	if !errors.As(err, &response) {
		return "Нет ответа от локального клиента"
	}
	switch response.status {
	case http.StatusConflict:
		return "Тест скорости уже выполняется"
	case http.StatusGatewayTimeout:
		return "Истекло время проверки"
	default:
		return "Проверка недоступна. Проверьте туннели и диагностику удаленного сервера."
	}
}

func pingSummary(report diagnostics.PingReport) string {
	var result strings.Builder
	fmt.Fprintln(&result, timestamp(report.At))
	for _, tunnel := range report.Tunnels {
		fmt.Fprintf(&result, "Туннель %s • ответы %d/%d • без ответа %.0f%%\n", tunnel.Tunnel, tunnel.Replies, tunnel.Sent, tunnel.NoReplyPct)
		fmt.Fprintf(&result, "RTT: мин. %s · медиана %s · макс. %s · разброс %s\n",
			value(tunnel.MinimumMS, " мс"), value(tunnel.MedianMS, " мс"), value(tunnel.MaximumMS, " мс"), value(tunnel.JitterMS, " мс"))
	}
	return strings.TrimSpace(result.String())
}

func speedSummary(report diagnostics.SpeedReport) string {
	line := func(direction string, sample diagnostics.SpeedSample) string {
		return fmt.Sprintf("%s: %.2f Мбит/с за %.2f с (%s)", direction, sample.Megabits,
			sample.Milliseconds/1000, byteSize(float64(sample.Bytes)))
	}
	return strings.Join([]string{
		timestamp(report.At), line("Загрузка", report.Download), line("Отдача", report.Upload),
	}, "\n")
}
