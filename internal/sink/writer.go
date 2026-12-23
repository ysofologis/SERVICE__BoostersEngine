// Package sink projects committed outbox events from NATS JetStream into
// ClickHouse tables and materialized views.
package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Writer inserts rows and runs analytical queries against the columnar store.
type Writer interface {
	InsertRows(ctx context.Context, table string, rows []map[string]any) error
	QueryRows(ctx context.Context, query string) ([]map[string]any, error)
}

// HTTPWriter uses ClickHouse's HTTP interface with JSONEachRow framing.
type HTTPWriter struct {
	URL      string
	Database string
	User     string
	Password string
	Client   *http.Client
}

// NewHTTPWriter creates a ClickHouse HTTP writer with a 10s client timeout.
func NewHTTPWriter(baseURL, database, user, password string) *HTTPWriter {
	return &HTTPWriter{
		URL: strings.TrimRight(baseURL, "/"), Database: database,
		User: user, Password: password, Client: &http.Client{Timeout: 10 * time.Second},
	}
}

// InsertRows writes a batch of JSONEachRow records to one table.
func (w *HTTPWriter) InsertRows(ctx context.Context, table string, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	var body bytes.Buffer
	for _, row := range rows {
		b, err := json.Marshal(row)
		if err != nil {
			return err
		}
		body.Write(b)
		body.WriteByte('\n')
	}
	q := url.Values{}
	q.Set("query", fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", w.Database, table))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL+"/?"+q.Encode(), &body)
	if err != nil {
		return err
	}
	w.auth(req)
	resp, err := w.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("clickhouse insert %s: http %d: %s", table, resp.StatusCode, string(b))
	}
	return nil
}

// QueryRows executes a SELECT and decodes JSONEachRow lines into maps.
func (w *HTTPWriter) QueryRows(ctx context.Context, query string) ([]map[string]any, error) {
	q := strings.TrimSpace(query)
	if !strings.Contains(strings.ToUpper(q), "FORMAT JSONEACHROW") {
		q += " FORMAT JSONEachRow"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL+"/", strings.NewReader(q))
	if err != nil {
		return nil, err
	}
	w.auth(req)
	resp, err := w.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("clickhouse query: http %d: %s", resp.StatusCode, string(b))
	}
	var out []map[string]any
	dec := json.NewDecoder(resp.Body)
	for {
		var row map[string]any
		if err := dec.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}

func (w *HTTPWriter) auth(req *http.Request) {
	if w.User != "" {
		req.SetBasicAuth(w.User, w.Password)
	}
}
