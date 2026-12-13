package nmonit

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// DefaultTimeout bounds control operations (allocate, free, capacity).
	DefaultTimeout = 30 * time.Second
	// DefaultChunkSize bounds one read/write request. The control plane caps
	// request bodies at 32 MiB and JSON base64 expands payloads by 4/3, so
	// 8 MiB leaves comfortable headroom.
	DefaultChunkSize = 8 << 20
)

// Kind is the sort of cluster memory a segment holds.
type Kind string

const (
	// KindRAM is a reservation on a node's physical RAM.
	KindRAM Kind = "ram"
	// KindVRAM is a reservation on a node's GPU device memory.
	KindVRAM Kind = "vram"
)

// Errors reported by this package.
var (
	// ErrNoCapacity means no node has enough free memory for the request.
	ErrNoCapacity = errors.New("nmonit: cluster has no free capacity")
	// ErrUnknownAllocation means the cluster does not know the allocation ID.
	ErrUnknownAllocation = errors.New("nmonit: unknown allocation")
	// ErrOutOfRange means an access fell outside the segment.
	ErrOutOfRange = errors.New("nmonit: access outside the segment")
	// ErrClosed means the segment has already been freed.
	ErrClosed = errors.New("nmonit: segment has been freed")
)

// APIError is a non-2xx response from the control plane.
type APIError struct {
	Status  int    // HTTP status code
	Message string // error text from the response body
}

func (e *APIError) Error() string {
	return fmt.Sprintf("nmonit: %s (%d)", e.Message, e.Status)
}

// Is makes errors.Is(err, ErrNoCapacity) work for a shortfall reported by the
// control plane, and likewise for unknown allocations.
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrNoCapacity:
		return e.Status == http.StatusInsufficientStorage
	case ErrUnknownAllocation:
		return e.Status == http.StatusNotFound
	default:
		return false
	}
}

// Config configures a Client.
type Config struct {
	// Server is the control-plane REST base URL, e.g. http://host:8080.
	Server string
	// APIKey is the control-plane API key, if one is configured.
	APIKey string
	// CACert is a PEM CA bundle for HTTPS servers with a private CA.
	CACert []byte
	// HTTPClient overrides the default client (optional).
	HTTPClient *http.Client
	// Timeout bounds control operations; DefaultTimeout when zero.
	Timeout time.Duration
	// ChunkSize bounds one read/write request; DefaultChunkSize when zero.
	ChunkSize int
}

// Client talks to one control plane.
type Client struct {
	base      *url.URL
	apiKey    string
	http      *http.Client
	timeout   time.Duration
	chunkSize int
}

// New creates a client for a control plane.
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Server) == "" {
		return nil, errors.New("nmonit: Server must not be empty")
	}
	base, err := url.Parse(strings.TrimRight(cfg.Server, "/"))
	if err != nil {
		return nil, fmt.Errorf("nmonit: invalid Server: %w", err)
	}
	if base.Scheme != "http" && base.Scheme != "https" {
		return nil, fmt.Errorf("nmonit: Server scheme must be http or https, got %q", base.Scheme)
	}

	if len(cfg.CACert) > 0 && base.Scheme != "https" {
		return nil, errors.New("nmonit: CACert requires an https:// Server")
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		if len(cfg.CACert) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(cfg.CACert) {
				return nil, errors.New("nmonit: CACert contains no valid PEM certificate")
			}
			transport.TLSClientConfig = &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			}
		}
		httpClient = &http.Client{Transport: transport}
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	chunk := cfg.ChunkSize
	if chunk <= 0 {
		chunk = DefaultChunkSize
	}

	return &Client{base: base, apiKey: cfg.APIKey, http: httpClient, timeout: timeout, chunkSize: chunk}, nil
}

// Allocation describes a reservation held on one node.
type Allocation struct {
	ID        string    `json:"allocation_id"`
	NodeID    string    `json:"node_id"`
	Kind      Kind      `json:"kind"`
	SizeBytes uint64    `json:"size_bytes"`
	GPUIndex  int32     `json:"gpu_index,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty"`
}

// AllocateOptions restricts where an allocation may live.
type AllocateOptions struct {
	// NodeID pins the allocation to one node; empty lets the scheduler choose.
	NodeID string
	// GPUIndex pins VRAM to a device index; nil lets the scheduler choose.
	GPUIndex *int32
}

// Capacity is the cluster's pooled free memory, as reported by the control
// plane. Applications use it to decide whether to borrow remote memory at all.
type Capacity struct {
	Totals Totals `json:"totals"`
	Nodes  []Node `json:"nodes"`
}

// Totals aggregates pooled capacity across the cluster.
type Totals struct {
	Nodes        int     `json:"nodes"`
	CPUCores     int     `json:"cpu_cores"`
	CPUFreeCores float64 `json:"cpu_free_cores"`
	RAMTotal     uint64  `json:"ram_total_bytes"`
	RAMFree      uint64  `json:"ram_free_bytes"`
	VRAMTotal    uint64  `json:"vram_total_bytes"`
	VRAMFree     uint64  `json:"vram_free_bytes"`
	LeasedRAM    uint64  `json:"leased_ram_bytes"`
	LeasedVRAM   uint64  `json:"leased_vram_bytes"`
	Allocations  int     `json:"allocations"`
	Tasks        int     `json:"running_tasks"`
}

// Node is the pooled capacity of one node.
type Node struct {
	NodeID     string `json:"node_id"`
	Hostname   string `json:"hostname"`
	Address    string `json:"address"`
	Reachable  bool   `json:"reachable"`
	CPUCores   int    `json:"cpu_cores"`
	RAMTotal   uint64 `json:"ram_total_bytes"`
	RAMFree    uint64 `json:"ram_free_bytes"`
	VRAMTotal  uint64 `json:"vram_total_bytes"`
	VRAMFree   uint64 `json:"vram_free_bytes"`
	LeasedRAM  uint64 `json:"leased_ram_bytes"`
	LeasedVRAM uint64 `json:"leased_vram_bytes"`
}

// Capacity reports what the cluster can lend right now.
func (c *Client) Capacity(ctx context.Context) (*Capacity, error) {
	var out Capacity
	if err := c.do(ctx, http.MethodGet, "/api/v1/pool", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AllocateRAM reserves real RAM somewhere in the cluster.
func (c *Client) AllocateRAM(ctx context.Context, size uint64, opts *AllocateOptions) (*Segment, error) {
	return c.allocate(ctx, KindRAM, size, opts)
}

// AllocateVRAM reserves real VRAM on a cluster GPU.
func (c *Client) AllocateVRAM(ctx context.Context, size uint64, opts *AllocateOptions) (*Segment, error) {
	return c.allocate(ctx, KindVRAM, size, opts)
}

func (c *Client) allocate(ctx context.Context, kind Kind, size uint64, opts *AllocateOptions) (*Segment, error) {
	if size == 0 {
		return nil, errors.New("nmonit: size must be > 0")
	}
	body := map[string]any{"size_bytes": size}
	if opts != nil {
		if opts.NodeID != "" {
			body["node_id"] = opts.NodeID
		}
		if opts.GPUIndex != nil {
			body["gpu_index"] = *opts.GPUIndex
		}
	}

	path := "/api/v1/allocations/memory"
	if kind == KindVRAM {
		path = "/api/v1/allocations/gpu"
	}

	var alloc Allocation
	if err := c.do(ctx, http.MethodPost, path, body, &alloc); err != nil {
		return nil, err
	}
	return &Segment{client: c, alloc: alloc}, nil
}

// Attach returns a Segment for an allocation that already exists, so a second
// process (or a restarted one) can use memory it did not allocate.
func (c *Client) Attach(ctx context.Context, id string) (*Segment, error) {
	if id == "" {
		return nil, errors.New("nmonit: allocation ID must not be empty")
	}
	var allocs []Allocation
	if err := c.do(ctx, http.MethodGet, "/api/v1/allocations", nil, &allocs); err != nil {
		return nil, err
	}
	for _, a := range allocs {
		if a.ID == id {
			return &Segment{client: c, alloc: a}, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrUnknownAllocation, id)
}

// do performs one REST call and decodes the response into out (nil = discard).
func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("nmonit: encode request: %w", err)
		}
		payload = bytes.NewReader(encoded)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base.String()+path, payload)
	if err != nil {
		return fmt.Errorf("nmonit: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("nmonit: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	// Read a little more than a chunk so a truncated body is detectable.
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(c.chunkSize)*2+maxMetadataBytes))
	if err != nil {
		return fmt.Errorf("nmonit: read %s: %w", path, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var apiErr struct {
			Error string `json:"error"`
		}
		message := ""
		if json.Unmarshal(raw, &apiErr) == nil {
			message = apiErr.Error
		}
		if message == "" {
			message = strings.TrimSpace(string(raw))
		}
		if message == "" {
			message = http.StatusText(resp.StatusCode)
		}
		return &APIError{Status: resp.StatusCode, Message: message}
	}

	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("nmonit: decode %s: %w", path, err)
	}
	return nil
}

// maxMetadataBytes covers non-payload parts of a response.
const maxMetadataBytes = 1 << 20
