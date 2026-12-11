package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/mux"
)

type statePanel struct {
	side, title               string
	status, system, transport *widget.Label
	busy                      bool
	at                        time.Time
}

func newStatePanel(side, title string) *statePanel {
	return &statePanel{
		side: side, title: title, status: bodyLabel("Ожидание данных…"),
		system: bodyLabel(""), transport: bodyLabel(""),
	}
}

func (p *statePanel) content() fyne.CanvasObject {
	details := container.NewVBox(p.system, widget.NewSeparator(), p.transport)
	return container.NewBorder(container.NewVBox(heading(p.title), p.status), nil, nil, nil, container.NewVScroll(details))
}

func (p *statePanel) refresh(ctx context.Context, api diagnosticsClient, dispatch func(func())) {
	if p.busy {
		return
	}
	p.busy = true
	go func() {
		snapshot, err := api.state(ctx, p.side)
		dispatch(func() {
			if ctx.Err() == nil {
				p.apply(snapshot, err)
			}
		})
	}()
}

func (p *statePanel) apply(snapshot diagnostics.Snapshot, err error) {
	p.busy = false
	if err != nil {
		status := unavailable(p.side, err)
		if !p.at.IsZero() {
			status += "\nПоследний снимок: " + timestamp(p.at)
		}
		p.status.SetText(status)
		return
	}
	p.at = snapshot.System.At
	p.status.SetText("На связи • " + timestamp(p.at))
	p.system.SetText(systemSummary(snapshot.System))
	p.transport.SetText(transportSummary(snapshot))
}

func unavailable(side string, err error) string {
	var response *apiError
	if !errors.As(err, &response) {
		return "Нет связи с локальным клиентом"
	}
	if side == "server" {
		return "Диагностика удаленного сервера недоступна"
	}
	return "Данные клиента недоступны"
}

func systemSummary(s diagnostics.System) string {
	var details strings.Builder
	fmt.Fprintf(&details, "%s • %s %s\n", s.Host, s.OS, s.Kernel)
	fmt.Fprintf(&details, "Время работы: система %s · процесс %s\n", uptime(s.UptimeSeconds), uptime(s.ProcessUptimeSeconds))
	fmt.Fprintf(&details, "CPU: система %s · процесс %s · ядер %d\n", value(s.CPUPercent, "%"), value(s.ProcessCPUPercent, "%"), s.CPUs)
	memory := "—"
	if s.MemoryTotal > 0 && s.MemoryAvailable <= s.MemoryTotal {
		memory = byteSize(float64(s.MemoryTotal-s.MemoryAvailable)) + " / " + byteSize(float64(s.MemoryTotal))
	}
	fmt.Fprintf(&details, "Память: %s · RSS %s\n", memory, byteSize(float64(s.ProcessRSS)))
	fmt.Fprintln(&details, "\nСетевые интерфейсы")
	if len(s.Interfaces) == 0 {
		fmt.Fprintln(&details, "Нет данных")
	}
	for _, iface := range s.Interfaces {
		fmt.Fprintf(&details, "%s: ↓ %s · ↑ %s\n", iface.Name, byteRate(iface.RxPerSec), byteRate(iface.TxPerSec))
		fmt.Fprintf(&details, "  Всего: ↓ %s · ↑ %s\n", byteSize(float64(iface.RxBytes)), byteSize(float64(iface.TxBytes)))
	}
	return strings.TrimSpace(details.String())
}

func transportSummary(snapshot diagnostics.Snapshot) string {
	var details strings.Builder
	tunnels := snapshot.Connection.Tunnels
	if snapshot.Side == "client" {
		fmt.Fprintf(&details, "Туннели: %d из %d · потоки: %d\n", len(tunnels), len(snapshot.Configured), snapshot.Connection.ActiveStreams)
		active := make(map[string]mux.LinkState, len(tunnels))
		for _, tunnel := range tunnels {
			active[tunnel.ID] = tunnel
		}
		for _, item := range snapshot.Configured {
			id := fmt.Sprint(item.Index)
			fmt.Fprintf(&details, "#%s · %s · %s · переподключений: %d\n", id, item.Type, tunnelStatus(item.State), item.Reconnects)
			if tunnel, ok := active[id]; ok {
				fmt.Fprintln(&details, linkSummary(tunnel))
			}
		}
	} else {
		fmt.Fprintf(&details, "Туннели: %d · потоки: %d\n", len(tunnels), snapshot.Connection.ActiveStreams)
		for _, tunnel := range tunnels {
			fmt.Fprintf(&details, "#%s %s\n", tunnel.ID, linkSummary(tunnel))
		}
		fmt.Fprintln(&details, "\nВыходы удаленного сервера")
		if len(snapshot.Egress) == 0 {
			fmt.Fprintln(&details, "Нет открытых выходов")
		}
		for _, egress := range snapshot.Egress {
			id := egress.ProxyID
			if egress.Direct {
				id = "Прямой выход"
			}
			fmt.Fprintf(&details, "%s: потоков %d · соединений %d · ошибок %d\n", id, egress.ActiveStreams, egress.Connections, egress.Errors)
			fmt.Fprintf(&details, "  Трафик %s · подключение %d мс", byteSize(float64(egress.Bytes)), egress.LastConnectMS)
			if egress.BytesPerSecond > 0 {
				fmt.Fprintf(&details, " · %s", byteRate(&egress.BytesPerSecond))
			}
			fmt.Fprintln(&details)
		}
	}
	return strings.TrimSpace(details.String())
}

func linkSummary(tunnel mux.LinkState) string {
	rtt := "—"
	if tunnel.RTTMilliseconds > 0 {
		rtt = value(&tunnel.RTTMilliseconds, " мс")
	}
	return fmt.Sprintf("  RTT %s · принято %s · отправлено %s", rtt,
		byteSize(float64(tunnel.ReceivedDataBytes)), byteSize(float64(tunnel.SentDataBytes)))
}

func tunnelStatus(state string) string {
	switch state {
	case "registered":
		return "подключён"
	case "connecting":
		return "подключение"
	case "retrying":
		return "повторное подключение"
	case "authentication_failed":
		return "ошибка аутентификации"
	case "waiting":
		return "ожидание"
	case "stopped":
		return "остановлен"
	default:
		return state
	}
}

func timestamp(at time.Time) string {
	return at.Local().Format("02.01.2006 15:04:05")
}

func value(number *float64, unit string) string {
	if number == nil {
		return "—"
	}
	return fmt.Sprintf("%.1f%s", *number, unit)
}

func byteRate(rate *float64) string {
	if rate == nil {
		return "—"
	}
	return byteSize(*rate) + "/с"
}

func byteSize(number float64) string {
	for _, unit := range []string{"Б", "КиБ", "МиБ", "ГиБ"} {
		if number < 1024 || unit == "ГиБ" {
			if unit == "Б" {
				return fmt.Sprintf("%.0f %s", number, unit)
			}
			return fmt.Sprintf("%.1f %s", number, unit)
		}
		number /= 1024
	}
	return "—"
}

func uptime(seconds uint64) string {
	hours := seconds / 3600
	if hours >= 24 {
		return fmt.Sprintf("%d д %d ч", hours/24, hours%24)
	}
	return fmt.Sprintf("%d ч %d мин", hours, seconds/60%60)
}
