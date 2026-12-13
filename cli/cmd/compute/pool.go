// Pooling commands: pooled cluster capacity, cross-node memory, and running
// work on the cluster's machines instead of the local one.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

// --- Wire shapes (mirrors the control-plane REST API) ---

type poolTotals struct {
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

type poolGPU struct {
	Index     int    `json:"index"`
	Vendor    string `json:"vendor"`
	Model     string `json:"model"`
	VRAMTotal uint64 `json:"vram_total_bytes"`
	VRAMFree  uint64 `json:"vram_free_bytes"`
}

type poolNode struct {
	NodeID       string    `json:"node_id"`
	Hostname     string    `json:"hostname"`
	Address      string    `json:"address"`
	Reachable    bool      `json:"reachable"`
	CPUCores     int       `json:"cpu_cores"`
	CPUFreeCores float64   `json:"cpu_free_cores"`
	RAMTotal     uint64    `json:"ram_total_bytes"`
	RAMFree      uint64    `json:"ram_free_bytes"`
	GPUs         []poolGPU `json:"gpus"`
	VRAMTotal    uint64    `json:"vram_total_bytes"`
	VRAMFree     uint64    `json:"vram_free_bytes"`
	LeasedRAM    uint64    `json:"leased_ram_bytes"`
	LeasedVRAM   uint64    `json:"leased_vram_bytes"`
	Leases       int       `json:"leases"`
}

type allocationInfo struct {
	ID        string    `json:"allocation_id"`
	NodeID    string    `json:"node_id"`
	Kind      string    `json:"kind"`
	SizeBytes uint64    `json:"size_bytes"`
	GPUIndex  int32     `json:"gpu_index,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type taskRecord struct {
	ID        string    `json:"task_id"`
	NodeID    string    `json:"node_id"`
	Command   []string  `json:"command"`
	CreatedAt time.Time `json:"created_at"`
}

type taskStatus struct {
	TaskID         string `json:"task_id"`
	NodeID         string `json:"node_id"`
	State          string `json:"state"`
	ExitCode       int32  `json:"exit_code"`
	StartedAt      string `json:"started_at"`
	FinishedAt     string `json:"finished_at"`
	Error          string `json:"error"`
	LimitsEnforced bool   `json:"limits_enforced"`
}

type taskOutput struct {
	TaskID    string `json:"task_id"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Truncated bool   `json:"truncated"`
}

type poolResponse struct {
	Totals      poolTotals       `json:"totals"`
	Nodes       []poolNode       `json:"nodes"`
	Allocations []allocationInfo `json:"allocations"`
	Tasks       []taskRecord     `json:"tasks"`
}

// exitStatus lets a command report the remote task's exit code to the shell.
type exitStatus struct {
	code    int
	message string
}

func (e *exitStatus) Error() string { return e.message }

// --- Commands ---

func newRevokeCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <node-id>",
		Short: "Invalidate a node's credential for pooled CPU, RAM and VRAM",
		Long: "Invalidate the credential a node uses for pooled resources.\n" +
			"The node is not restarted or taken offline: its heartbeat is rejected,\n" +
			"it reconnects and re-registers, and it receives a fresh credential\n" +
			"within about one heartbeat interval.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp struct {
				NodeID  string `json:"node_id"`
				Revoked bool   `json:"revoked"`
			}
			path := "/api/v1/nodes/" + url.PathEscape(args[0]) + "/revoke"
			if err := doJSON(opts, http.MethodPost, path, nil, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), resp)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(),
				"revoked credential for %s; the node will re-register with a new one\n", resp.NodeID)
			return err
		},
	}
}

func newPoolCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:   "pool",
		Short: "Show pooled CPU, RAM and VRAM across the cluster",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var resp poolResponse
			if err := doJSON(opts, http.MethodGet, "/api/v1/pool", nil, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), resp)
			}
			printPool(cmd.OutOrStdout(), resp)
			return nil
		},
	}
}

func newAllocCmd(opts *options) *cobra.Command {
	var size, node string
	cmd := &cobra.Command{
		Use:   "alloc",
		Short: "Reserve real RAM on a cluster node",
		Long: "Reserve real, page-backed memory on a cluster node. The allocation\n" +
			"is backed by that machine's physical RAM and can be read and written\n" +
			"over the network with `compute write` and `compute read`.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body := map[string]any{"size": size}
			if node != "" {
				body["node_id"] = node
			}
			var alloc allocationInfo
			if err := doJSON(opts, http.MethodPost, "/api/v1/allocations/memory", body, &alloc); err != nil {
				return err
			}
			return printAllocation(cmd.OutOrStdout(), opts, alloc)
		},
	}
	cmd.Flags().StringVar(&size, "size", "", "size to reserve, e.g. 512M or 2G (required)")
	cmd.Flags().StringVar(&node, "node", "", "pin the allocation to one node")
	_ = cmd.MarkFlagRequired("size")
	return cmd
}

func newGPUAllocCmd(opts *options) *cobra.Command {
	var size, node string
	var gpu int32
	var anyGPU bool
	cmd := &cobra.Command{
		Use:   "gpu-alloc",
		Short: "Reserve real VRAM on a cluster node's GPU",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body := map[string]any{"size": size}
			if node != "" {
				body["node_id"] = node
			}
			if !anyGPU {
				body["gpu_index"] = gpu
			}
			var alloc allocationInfo
			if err := doJSON(opts, http.MethodPost, "/api/v1/allocations/gpu", body, &alloc); err != nil {
				return err
			}
			return printAllocation(cmd.OutOrStdout(), opts, alloc)
		},
	}
	cmd.Flags().StringVar(&size, "size", "", "VRAM to reserve, e.g. 1G (required)")
	cmd.Flags().StringVar(&node, "node", "", "pin the allocation to one node")
	cmd.Flags().Int32Var(&gpu, "gpu", 0, "GPU device index on that node")
	cmd.Flags().BoolVar(&anyGPU, "any-gpu", false, "let the scheduler pick the device")
	_ = cmd.MarkFlagRequired("size")
	return cmd
}

func newFreeCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:   "free <allocation-id>",
		Short: "Release a pooled memory or VRAM allocation",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp map[string]string
			if err := doJSON(opts, http.MethodDelete, "/api/v1/allocations/"+args[0], nil, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), resp)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "freed %s\n", args[0])
			return err
		},
	}
}

func newWriteCmd(opts *options) *cobra.Command {
	var offset uint64
	var data, dataFile string
	cmd := &cobra.Command{
		Use:   "write <allocation-id>",
		Short: "Write bytes into a pooled allocation (another machine's memory)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			payload, err := readPayload(data, dataFile)
			if err != nil {
				return err
			}
			body := map[string]any{"offset": offset, "data": payload}
			var resp struct {
				BytesWritten uint64 `json:"bytes_written"`
			}
			if err := doJSON(opts, http.MethodPost, "/api/v1/allocations/"+args[0]+"/write", body, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), resp)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "wrote %d bytes at offset %d\n", resp.BytesWritten, offset)
			return err
		},
	}
	cmd.Flags().Uint64Var(&offset, "offset", 0, "byte offset within the allocation")
	cmd.Flags().StringVar(&data, "data", "", "bytes to write (use - for stdin)")
	cmd.Flags().StringVar(&dataFile, "data-file", "", "read the bytes to write from this file")
	return cmd
}

func newReadCmd(opts *options) *cobra.Command {
	var offset, length uint64
	cmd := &cobra.Command{
		Use:   "read <allocation-id>",
		Short: "Read bytes out of a pooled allocation",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if length == 0 {
				return errors.New("--length must be > 0")
			}
			body := map[string]any{"offset": offset, "length": length}
			var resp struct {
				Data []byte `json:"data"`
			}
			if err := doJSON(opts, http.MethodPost, "/api/v1/allocations/"+args[0]+"/read", body, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), map[string]any{
					"allocation_id": args[0],
					"offset":        offset,
					"data":          resp.Data,
				})
			}
			_, err := cmd.OutOrStdout().Write(resp.Data)
			return err
		},
	}
	cmd.Flags().Uint64Var(&offset, "offset", 0, "byte offset within the allocation")
	cmd.Flags().Uint64Var(&length, "length", 0, "number of bytes to read (required)")
	_ = cmd.MarkFlagRequired("length")
	return cmd
}

func newRunCmd(opts *options) *cobra.Command {
	var node string
	var cpu float64
	var memory, vram string
	var gpu int32
	var envs []string
	var noWait bool
	var poll time.Duration
	var wait time.Duration
	cmd := &cobra.Command{
		Use:   "run [flags] -- <command> [args...]",
		Short: "Run a command on whichever cluster node has the free resources",
		Long: "Run a command on a cluster node. Placement picks the node with the\n" +
			"most free CPU, RAM or VRAM matching the flags, so a GPU job lands on\n" +
			"the GPU node and a plain job can land anywhere. Output is streamed\n" +
			"back when the task finishes; the task's exit code becomes this\n" +
			"command's exit code.",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body := map[string]any{"command": args}
			if node != "" {
				body["node_id"] = node
			}
			if cpu > 0 {
				body["cpu_cores"] = cpu
			}
			if memory != "" {
				size, err := parseSize(memory)
				if err != nil {
					return err
				}
				body["memory_bytes"] = size
			}
			if vram != "" {
				size, err := parseSize(vram)
				if err != nil {
					return err
				}
				body["vram_bytes"] = size
				body["gpu_index"] = gpu
			}
			env, err := parseEnv(envs)
			if err != nil {
				return err
			}
			if len(env) > 0 {
				body["env"] = env
			}

			var rec taskRecord
			if err := doJSON(opts, http.MethodPost, "/api/v1/tasks", body, &rec); err != nil {
				return err
			}

			if opts.jsonOut {
				if err := writeJSON(cmd.OutOrStdout(), rec); err != nil {
					return err
				}
			} else if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "task %s on %s\n", rec.ID, rec.NodeID); err != nil {
				return err
			}
			if noWait {
				return nil
			}

			status, err := waitForTask(opts, rec.ID, poll, wait)
			if err != nil {
				return err
			}
			out, err := fetchTaskOutput(opts, rec.ID)
			if err != nil {
				return err
			}
			if out.Stdout != "" {
				if _, err := io.WriteString(cmd.OutOrStdout(), out.Stdout); err != nil {
					return err
				}
			}
			if out.Stderr != "" {
				if _, err := io.WriteString(cmd.ErrOrStderr(), out.Stderr); err != nil {
					return err
				}
			}
			if out.Truncated {
				fmt.Fprintln(cmd.ErrOrStderr(), "compute: output was truncated by the node agent")
			}

			// The remote task's exit code becomes this command's exit code, so
			// `compute run` behaves like running the command locally.
			switch status.State {
			case "completed":
				if status.ExitCode != 0 {
					return &exitStatus{code: int(status.ExitCode), message: fmt.Sprintf("task exited with code %d", status.ExitCode)}
				}
				return nil
			case "failed":
				code := int(status.ExitCode)
				if code <= 0 {
					code = 1
				}
				msg := fmt.Sprintf("task failed on %s (exit %d)", status.NodeID, code)
				if status.Error != "" {
					msg += ": " + status.Error
				}
				return &exitStatus{code: code, message: msg}
			case "cancelled":
				return &exitStatus{code: 130, message: "task was cancelled"}
			default:
				msg := fmt.Sprintf("task %s on %s", status.State, status.NodeID)
				if status.Error != "" {
					msg += ": " + status.Error
				}
				return &exitStatus{code: 1, message: msg}
			}
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "pin the task to one node")
	cmd.Flags().Float64Var(&cpu, "cpu", 0, "minimum free CPU cores required")
	cmd.Flags().StringVar(&memory, "memory", "", "minimum free RAM required, e.g. 2G")
	cmd.Flags().StringVar(&vram, "vram", "", "minimum free VRAM required, e.g. 4G (pins the task to a GPU)")
	cmd.Flags().Int32Var(&gpu, "gpu", -1, "GPU device index to use with --vram")
	cmd.Flags().StringArrayVar(&envs, "env", nil, "KEY=VALUE environment variable (repeatable)")
	cmd.Flags().BoolVar(&noWait, "no-wait", false, "submit and return the task ID without waiting")
	cmd.Flags().DurationVar(&poll, "poll", 250*time.Millisecond, "status poll interval")
	cmd.Flags().DurationVar(&wait, "timeout", 10*time.Minute, "how long to wait for the task to finish")
	return cmd
}

func newTasksCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:     "tasks",
		Aliases: []string{"ps"},
		Short:   "List tasks scheduled across the cluster",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var tasks []taskRecord
			if err := doJSON(opts, http.MethodGet, "/api/v1/tasks", nil, &tasks); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), tasks)
			}
			if len(tasks) == 0 {
				_, err := fmt.Fprintln(cmd.OutOrStdout(), "No tasks scheduled.")
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "TASK\tNODE\tCOMMAND\tCREATED")
			for _, t := range tasks {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", t.ID, t.NodeID, strings.Join(t.Command, " "), t.CreatedAt.Format(time.RFC3339))
			}
			return tw.Flush()
		},
	}
}

func newTaskCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:     "task <task-id>",
		Aliases: []string{"status-task"},
		Short:   "Show the live state of one cluster task",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var status taskStatus
			if err := doJSON(opts, http.MethodGet, "/api/v1/tasks/"+args[0], nil, &status); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), status)
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintf(tw, "task\t%s\n", status.TaskID)
			fmt.Fprintf(tw, "node\t%s\n", status.NodeID)
			fmt.Fprintf(tw, "state\t%s\n", status.State)
			if status.State == "completed" || status.State == "failed" || status.State == "cancelled" {
				fmt.Fprintf(tw, "exit code\t%d\n", status.ExitCode)
			}
			if status.StartedAt != "" {
				fmt.Fprintf(tw, "started\t%s\n", status.StartedAt)
			}
			if status.FinishedAt != "" {
				fmt.Fprintf(tw, "finished\t%s\n", status.FinishedAt)
			}
			if status.Error != "" {
				fmt.Fprintf(tw, "error\t%s\n", status.Error)
			}
			enforced := "no (ran unthrottled)"
			if status.LimitsEnforced {
				enforced = "yes (cgroup)"
			}
			fmt.Fprintf(tw, "limits\t%s\n", enforced)
			return tw.Flush()
		},
	}
}

func newLogsCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:   "logs <task-id>",
		Short: "Print the captured output of a cluster task",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			out, err := fetchTaskOutput(opts, args[0])
			if err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), out)
			}
			if _, err := io.WriteString(cmd.OutOrStdout(), out.Stdout); err != nil {
				return err
			}
			if _, err := io.WriteString(cmd.ErrOrStderr(), out.Stderr); err != nil {
				return err
			}
			return nil
		},
	}
}

func newCancelCmd(opts *options) *cobra.Command {
	return &cobra.Command{
		Use:   "cancel <task-id>",
		Short: "Stop a running cluster task",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp map[string]string
			if err := doJSON(opts, http.MethodDelete, "/api/v1/tasks/"+args[0], nil, &resp); err != nil {
				return err
			}
			if opts.jsonOut {
				return writeJSON(cmd.OutOrStdout(), resp)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "cancelled %s\n", args[0])
			return err
		},
	}
}

// --- Helpers ---

func printPool(w io.Writer, resp poolResponse) {
	t := resp.Totals
	fmt.Fprintf(w, "Cluster pool: %d node(s)\n", t.Nodes)
	fmt.Fprintf(w, "  CPU   %.1f / %d cores free\n", t.CPUFreeCores, t.CPUCores)
	fmt.Fprintf(w, "  RAM   %s free / %s total  (%s leased)\n", humanBytes(t.RAMFree), humanBytes(t.RAMTotal), humanBytes(t.LeasedRAM))
	fmt.Fprintf(w, "  VRAM  %s free / %s total  (%s leased)\n", humanBytes(t.VRAMFree), humanBytes(t.VRAMTotal), humanBytes(t.LeasedVRAM))
	fmt.Fprintf(w, "  %d allocation(s), %d task(s)\n\n", t.Allocations, t.Tasks)

	if len(resp.Nodes) == 0 {
		fmt.Fprintln(w, "No nodes registered.")
		return
	}
	sort.Slice(resp.Nodes, func(i, j int) bool { return resp.Nodes[i].NodeID < resp.Nodes[j].NodeID })

	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tSTATE\tCPU FREE\tRAM FREE\tVRAM FREE\tLEASED\tADDRESS")
	for _, n := range resp.Nodes {
		state := "pooled"
		if !n.Reachable {
			state = "monitor-only"
		}
		fmt.Fprintf(tw, "%s\t%s\t%.1f/%d\t%s/%s\t%s/%s\t%s\t%s\n",
			n.NodeID, state, n.CPUFreeCores, n.CPUCores,
			humanBytes(n.RAMFree), humanBytes(n.RAMTotal),
			humanBytes(n.VRAMFree), humanBytes(n.VRAMTotal),
			humanBytes(n.LeasedRAM+n.LeasedVRAM), n.Address)
	}
	_ = tw.Flush()

	if len(resp.Allocations) > 0 {
		fmt.Fprintln(w)
		tw = tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ALLOCATION\tKIND\tNODE\tSIZE\tGPU")
		for _, a := range resp.Allocations {
			gpu := "-"
			if a.Kind == "vram" {
				gpu = fmt.Sprintf("%d", a.GPUIndex)
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", a.ID, a.Kind, a.NodeID, humanBytes(a.SizeBytes), gpu)
		}
		_ = tw.Flush()
	}
}

func printAllocation(w io.Writer, opts *options, alloc allocationInfo) error {
	if opts.jsonOut {
		return writeJSON(w, alloc)
	}
	fmt.Fprintf(w, "allocation %s\n", alloc.ID)
	fmt.Fprintf(w, "  node  %s\n", alloc.NodeID)
	fmt.Fprintf(w, "  kind  %s\n", alloc.Kind)
	fmt.Fprintf(w, "  size  %s\n", humanBytes(alloc.SizeBytes))
	if alloc.Kind == "vram" {
		fmt.Fprintf(w, "  gpu   %d\n", alloc.GPUIndex)
	}
	return nil
}

func waitForTask(opts *options, id string, poll, timeout time.Duration) (*taskStatus, error) {
	if poll <= 0 {
		poll = 250 * time.Millisecond
	}
	deadline := time.Now().Add(timeout)
	for {
		var status taskStatus
		if err := doJSON(opts, http.MethodGet, "/api/v1/tasks/"+id, nil, &status); err != nil {
			return nil, err
		}
		switch status.State {
		case "completed", "failed", "cancelled", "preempted", "unknown":
			return &status, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("task %s still %s after %s (id: %s)", id, status.State, timeout, id)
		}
		time.Sleep(poll)
	}
}

func fetchTaskOutput(opts *options, id string) (*taskOutput, error) {
	var out taskOutput
	if err := doJSON(opts, http.MethodGet, "/api/v1/tasks/"+id+"/output", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func readPayload(data, dataFile string) ([]byte, error) {
	switch {
	case data == "-" && dataFile != "":
		return nil, errors.New("use either --data or --data-file")
	case dataFile != "":
		payload, err := os.ReadFile(dataFile)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", dataFile, err)
		}
		return payload, nil
	case data == "-":
		payload, err := io.ReadAll(io.LimitReader(os.Stdin, maxRequestBody))
		if err != nil {
			return nil, fmt.Errorf("read stdin: %w", err)
		}
		return payload, nil
	case data != "":
		return []byte(data), nil
	default:
		return nil, errors.New("provide --data (use - for stdin) or --data-file")
	}
}

func parseEnv(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		key, value, ok := strings.Cut(pair, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid --env %q, expected KEY=VALUE", pair)
		}
		out[key] = value
	}
	return out, nil
}

// parseSize parses "512M", "4G", "1T", or a plain byte count.
func parseSize(input string) (uint64, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return 0, errors.New("size must not be empty")
	}
	multiplier := uint64(1)
	switch strings.ToUpper(s[len(s)-1:]) {
	case "K":
		multiplier = 1 << 10
		s = s[:len(s)-1]
	case "M":
		multiplier = 1 << 20
		s = s[:len(s)-1]
	case "G":
		multiplier = 1 << 30
		s = s[:len(s)-1]
	case "T":
		multiplier = 1 << 40
		s = s[:len(s)-1]
	}
	var value uint64
	if _, err := fmt.Sscanf(strings.TrimSpace(s), "%d", &value); err != nil {
		return 0, fmt.Errorf("invalid size %q", input)
	}
	return value * multiplier, nil
}

// humanBytes renders a byte count compactly.
func humanBytes(bytes uint64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := uint64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// marshalBody is used by doJSON for request bodies; kept here so the pooling
// commands and the inventory commands share one encoding path.
func marshalBody(body any) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	return json.Marshal(body)
}
