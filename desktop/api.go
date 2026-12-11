package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/logging"
)

type diagnosticsClient struct {
	http *http.Client
}

type apiError struct {
	status int
	detail string
}

func (err *apiError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", err.status, err.detail)
}

func (client diagnosticsClient) state(ctx context.Context, side string) (diagnostics.Snapshot, error) {
	var result diagnostics.Snapshot
	err := client.request(ctx, http.MethodGet, "state", url.Values{"side": {side}}, &result)
	return result, err
}

func (client diagnosticsClient) logs(ctx context.Context, side string, query logging.Query) (logging.Page, error) {
	values := url.Values{"side": {side}, "limit": {strconv.Itoa(query.Limit)}}
	if query.Level != "" {
		values.Set("level", query.Level)
	}
	if query.Cursor != "" {
		values.Set("cursor", query.Cursor)
	}
	if !query.Since.IsZero() {
		values.Set("since", query.Since.UTC().Format(time.RFC3339Nano))
	}
	var result logging.Page
	err := client.request(ctx, http.MethodGet, "logs", values, &result)
	return result, err
}

func (client diagnosticsClient) ping(ctx context.Context) (diagnostics.PingReport, error) {
	var result diagnostics.PingReport
	err := client.request(ctx, http.MethodPost, "quality/ping", nil, &result)
	return result, err
}

func (client diagnosticsClient) speed(ctx context.Context, bytes int64) (diagnostics.SpeedReport, error) {
	var result diagnostics.SpeedReport
	err := client.request(ctx, http.MethodPost, "quality/speed", url.Values{"bytes": {strconv.FormatInt(bytes, 10)}}, &result)
	return result, err
}

func (client diagnosticsClient) request(ctx context.Context, method, path string, values url.Values, result any) error {
	endpoint := url.URL{Scheme: "http", Host: "multitunnel.local", Path: "/v1/" + path, RawQuery: values.Encode()}
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), nil)
	if err != nil {
		return err
	}
	resp, err := client.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	const maxResponse = 4 << 20
	decoder := json.NewDecoder(io.LimitReader(resp.Body, maxResponse))
	if resp.StatusCode != http.StatusOK {
		var failure struct {
			Error string `json:"error"`
		}
		if err := decoder.Decode(&failure); err != nil {
			failure.Error = http.StatusText(resp.StatusCode)
		}
		return &apiError{status: resp.StatusCode, detail: failure.Error}
	}
	return decoder.Decode(result)
}
