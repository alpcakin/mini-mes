// Package erp holds the messages between the MES and the order system (ERP),
// and the HTTP client that the MES uses to send production reports.
package erp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/alpcakin/mini-mes/internal/store"
)

// Client sends production reports to the order system.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NewClient returns a client with a time limit for each request.
func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL: baseURL,
		HTTP:    &http.Client{Timeout: 3 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)},
	}
}

// SendReport sends one report. The order system answers 2xx also for a
// report that it already has, so a report sent twice counts once.
func (c *Client) SendReport(ctx context.Context, r store.Report) error {
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/production-reports", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("send report %s: %w", r.ID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
		return fmt.Errorf("send report %s: order system answered %s: %s", r.ID, resp.Status, bytes.TrimSpace(msg))
	}
	return nil
}
