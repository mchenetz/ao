package pluginruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

func NewClient(baseURL, apiKey string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  strings.TrimSpace(apiKey),
		HTTP:    &http.Client{Timeout: timeout},
	}
}

func (c *Client) Execute(ctx context.Context, req ExecuteRequest) (ExecuteResponse, error) {
	if strings.TrimSpace(c.BaseURL) == "" {
		return ExecuteResponse{}, fmt.Errorf("plugin runtime base url is empty")
	}
	data, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/execute", bytes.NewReader(data))
	if err != nil {
		return ExecuteResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		httpReq.Header.Set("X-Plugin-Key", c.APIKey)
	}
	resp, err := c.HTTP.Do(httpReq)
	if err != nil {
		return ExecuteResponse{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	out := ExecuteResponse{}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &out)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if strings.TrimSpace(out.Error) == "" {
			out.Error = strings.TrimSpace(string(raw))
		}
		if out.Error == "" {
			out.Error = fmt.Sprintf("plugin runtime error status %d", resp.StatusCode)
		}
		return out, fmt.Errorf(out.Error)
	}
	if out.Error != "" {
		return out, fmt.Errorf(out.Error)
	}
	return out, nil
}
