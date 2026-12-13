// Command remote-memory is an end-to-end example of the nmonit Go SDK.
//
// It talks to a live control plane and does what an application would do with
// pooled memory: read the cluster's free capacity, reserve real RAM on a node,
// move bytes in and out of that machine's memory, and release the allocation.
//
// Three modes:
//
//	roundtrip (default)  allocate, write with WriteAt, read back, verify, free
//	stream               stream a file into pooled RAM with io.Copy, keep it
//	read                 attach to that allocation from another process and
//	                     stream it back out with io.Copy, verifying its SHA-256
//
//	remote-memory --size 1M
//	remote-memory stream --file big.bin
//	remote-memory read --allocation <id> --sha256 <hex> --length <bytes>
//
// The node ID, the allocation ID and the bytes that come back are the control
// plane's answers, not local state: nothing is stored in this process.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ParadoxFuzzle/nmonit/sdk/go/nmonit"
)

func main() {
	cmd, args := splitCommand(os.Args[1:])

	var o options
	fs := flag.NewFlagSet("remote-memory", flag.ExitOnError)
	fs.Usage = func() { printUsage(os.Stderr) }
	fs.StringVar(&o.server, "server", envOr("NMONIT_SERVER", "http://localhost:8080"), "control-plane REST base URL")
	fs.StringVar(&o.apiKey, "api-key", os.Getenv("NMONIT_API_KEY"), "control-plane API key")
	fs.StringVar(&o.caCert, "ca-cert", os.Getenv("NMONIT_CA_CERT"), "CA certificate (PEM) for an HTTPS control plane")
	fs.StringVar(&o.node, "node", "", "pin the allocation to one node (default: the scheduler picks)")
	fs.DurationVar(&o.timeout, "timeout", 2*time.Minute, "timeout for the whole run")
	fs.StringVar(&o.size, "size", "", "allocation size, e.g. 512K, 1M, 2G (default: 1M for roundtrip, the file size for stream)")
	fs.StringVar(&o.text, "text", "hello from the nmonit SDK", "text written at offset 0 and read back (roundtrip)")
	fs.BoolVar(&o.keep, "keep", false, "leave the allocation in place instead of freeing it (roundtrip)")
	fs.StringVar(&o.file, "file", "", "file to stream into pooled RAM (stream)")
	fs.StringVar(&o.allocation, "allocation", "", "allocation ID to attach to (read)")
	fs.StringVar(&o.wantSHA, "sha256", "", "expected SHA-256 of the contents, hex (read)")
	fs.Uint64Var(&o.length, "length", 0, "bytes to read back (read; 0 = the whole allocation)")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	var err error
	switch cmd {
	case "roundtrip":
		err = runRoundtrip(&o)
	case "stream":
		err = runStream(&o)
	case "read":
		err = runRead(&o)
	default:
		fmt.Fprintf(os.Stderr, "remote-memory: unknown mode %q\n\n", cmd)
		printUsage(os.Stderr)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "remote-memory:", err)
		os.Exit(1)
	}
}

// splitCommand pulls an optional leading mode name out of the arguments, so
// `remote-memory --size 1M` still means roundtrip.
func splitCommand(args []string) (string, []string) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return args[0], args[1:]
	}
	return "roundtrip", args
}

type options struct {
	server     string
	apiKey     string
	caCert     string
	node       string
	timeout    time.Duration
	size       string
	text       string
	keep       bool
	file       string
	allocation string
	wantSHA    string
	length     uint64
}

// newClient builds an SDK client for the configured control plane.
func newClient(o *options) (*nmonit.Client, error) {
	var caPEM []byte
	if o.caCert != "" {
		pem, err := os.ReadFile(o.caCert)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate: %w", err)
		}
		caPEM = pem
	}
	return nmonit.New(nmonit.Config{
		Server:  o.server,
		APIKey:  o.apiKey,
		CACert:  caPEM,
		Timeout: 30 * time.Second,
	})
}

// printCapacity reports what the cluster can still lend.
func printCapacity(ctx context.Context, client *nmonit.Client) error {
	capacity, err := client.Capacity(ctx)
	if err != nil {
		return fmt.Errorf("read cluster capacity: %w", err)
	}
	fmt.Printf("cluster: %d node(s), %s RAM free, %s VRAM free, %d allocation(s)\n",
		capacity.Totals.Nodes,
		humanBytes(capacity.Totals.RAMFree),
		humanBytes(capacity.Totals.VRAMFree),
		capacity.Totals.Allocations)
	return nil
}

// ---------------------------------------------------------------------------
// roundtrip: allocate, write at two offsets, read back, verify, free
// ---------------------------------------------------------------------------

func runRoundtrip(o *options) error {
	sizeText := o.size
	if sizeText == "" {
		sizeText = "1M"
	}
	size, err := parseSize(sizeText)
	if err != nil {
		return err
	}

	client, err := newClient(o)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()

	if err := printCapacity(ctx, client); err != nil {
		return err
	}

	seg, err := client.AllocateRAM(ctx, size, &nmonit.AllocateOptions{NodeID: o.node})
	if err != nil {
		if errors.Is(err, nmonit.ErrNoCapacity) {
			return fmt.Errorf("no node can lend %s of RAM right now: %w", humanBytes(size), err)
		}
		return fmt.Errorf("allocate: %w", err)
	}
	if !o.keep {
		// Free is idempotent, so this is still safe after the explicit Free
		// below; it only matters on an early return.
		defer func() {
			if err := seg.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "remote-memory: release:", err)
			}
		}()
	}
	fmt.Printf("allocated %s of %s memory on node %s (allocation %s)\n",
		humanBytes(uint64(seg.Size())), seg.Kind(), seg.NodeID(), seg.ID())

	// Write at the start and at the very end: both offsets land on the node's
	// physical pages, not in this process.
	head := []byte(o.text)
	if uint64(len(head)) > size {
		return fmt.Errorf("--text is %d bytes, larger than the %s allocation", len(head), humanBytes(size))
	}
	if _, err := seg.WriteAt(head, 0); err != nil {
		return fmt.Errorf("write at offset 0: %w", err)
	}

	tail := []byte(fmt.Sprintf("end of allocation %s on %s", seg.ID(), seg.NodeID()))
	if uint64(len(tail)) > size {
		tail = tail[:int(size)]
	}
	tailOffset := int64(size) - int64(len(tail))
	if _, err := seg.WriteAt(tail, tailOffset); err != nil {
		return fmt.Errorf("write at offset %d: %w", tailOffset, err)
	}
	fmt.Printf("wrote %d bytes at offset 0 and %d bytes at offset %d\n", len(head), len(tail), tailOffset)

	gotHead := make([]byte, len(head))
	if _, err := seg.ReadAt(gotHead, 0); err != nil {
		return fmt.Errorf("read at offset 0: %w", err)
	}
	gotTail := make([]byte, len(tail))
	if _, err := seg.ReadAt(gotTail, tailOffset); err != nil {
		return fmt.Errorf("read at offset %d: %w", tailOffset, err)
	}
	if !bytes.Equal(gotHead, head) {
		return fmt.Errorf("read back %q at offset 0, want %q", gotHead, head)
	}
	if !bytes.Equal(gotTail, tail) {
		return fmt.Errorf("read back %q at offset %d, want %q", gotTail, tailOffset, tail)
	}
	fmt.Printf("verified %d bytes round-tripped through node %s\n", len(head)+len(tail), seg.NodeID())

	if o.keep {
		fmt.Printf("kept allocation %s; release it with: compute free %s\n", seg.ID(), seg.ID())
		return nil
	}
	if err := seg.Free(ctx); err != nil {
		return fmt.Errorf("free: %w", err)
	}
	fmt.Println("allocation freed")
	return nil
}

// ---------------------------------------------------------------------------
// stream: file -> io.Copy -> pooled RAM, kept for another process
// ---------------------------------------------------------------------------

func runStream(o *options) error {
	if o.file == "" {
		return errors.New("stream needs --file")
	}
	f, err := os.Open(o.file)
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return fmt.Errorf("%s is empty", o.file)
	}
	size := uint64(info.Size())
	if o.size != "" {
		want, err := parseSize(o.size)
		if err != nil {
			return err
		}
		if want < size {
			return fmt.Errorf("--size %s is smaller than %s", o.size, humanBytes(size))
		}
		size = want
	}

	client, err := newClient(o)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()

	if err := printCapacity(ctx, client); err != nil {
		return err
	}

	seg, err := client.AllocateRAM(ctx, size, &nmonit.AllocateOptions{NodeID: o.node})
	if err != nil {
		if errors.Is(err, nmonit.ErrNoCapacity) {
			return fmt.Errorf("no node can lend %s of RAM right now: %w", humanBytes(size), err)
		}
		return fmt.Errorf("allocate: %w", err)
	}
	fmt.Printf("allocated %s of %s memory on node %s (allocation %s)\n",
		humanBytes(uint64(seg.Size())), seg.Kind(), seg.NodeID(), seg.ID())

	// Segment is an io.Writer: io.Copy streams the file into remote memory in
	// chunk-sized requests, and the tee feeds the same bytes to the digest.
	digest := sha256.New()
	copied, err := io.Copy(seg, io.TeeReader(f, digest))
	if err != nil {
		// Do not leave node memory pinned behind a failed run.
		if ferr := seg.Free(ctx); ferr != nil {
			fmt.Fprintln(os.Stderr, "remote-memory: release:", ferr)
		}
		return fmt.Errorf("stream %s: %w", o.file, err)
	}
	expected := uint64(info.Size())
	if uint64(copied) != expected {
		return fmt.Errorf("streamed %d of %d bytes", copied, expected)
	}

	sum := hex.EncodeToString(digest.Sum(nil))
	fmt.Printf("streamed %s into node %s (allocation %s)\n", humanBytes(uint64(copied)), seg.NodeID(), seg.ID())
	fmt.Printf("sha256 %s\n", sum)
	fmt.Println("the allocation is kept so another process can attach to it; read it back with:")
	fmt.Printf("  remote-memory read --allocation %s --length %d --sha256 %s\n", seg.ID(), copied, sum)
	fmt.Printf("and free it with: compute free %s\n", seg.ID())
	return nil
}

// ---------------------------------------------------------------------------
// read: pooled RAM -> io.Copy -> digest, from a separate process
// ---------------------------------------------------------------------------

func runRead(o *options) error {
	if o.allocation == "" {
		return errors.New("read needs --allocation")
	}

	client, err := newClient(o)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()

	// Attach finds an allocation this process did not create: no handle was
	// passed between the two processes, only the ID.
	seg, err := client.Attach(ctx, o.allocation)
	if err != nil {
		if errors.Is(err, nmonit.ErrUnknownAllocation) {
			return fmt.Errorf("allocation %s is gone: %w", o.allocation, err)
		}
		return fmt.Errorf("attach: %w", err)
	}
	fmt.Printf("attached to %s of %s memory on node %s\n",
		humanBytes(uint64(seg.Size())), seg.Kind(), seg.NodeID())

	// Segment is an io.Reader: io.Copy pulls the bytes back in chunks.
	var source io.Reader = seg
	if o.length > 0 {
		if o.length > uint64(seg.Size()) {
			return fmt.Errorf("--length %d exceeds the %s allocation", o.length, humanBytes(uint64(seg.Size())))
		}
		source = io.LimitReader(seg, int64(o.length))
	}
	digest := sha256.New()
	readBack, err := io.Copy(digest, source)
	if err != nil {
		return fmt.Errorf("read allocation: %w", err)
	}

	sum := hex.EncodeToString(digest.Sum(nil))
	fmt.Printf("read %s back, sha256 %s\n", humanBytes(uint64(readBack)), sum)
	if o.wantSHA == "" {
		return nil
	}
	if !strings.EqualFold(o.wantSHA, sum) {
		return fmt.Errorf("sha256 mismatch: cluster returned %s, expected %s", sum, o.wantSHA)
	}
	fmt.Printf("contents match: the bytes streamed by the other process came back intact\n")
	return nil
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func printUsage(w io.Writer) {
	fmt.Fprint(w, `remote-memory — end-to-end example of the nmonit Go SDK

Modes:
  roundtrip (default)  allocate RAM, write bytes with WriteAt, read them back,
                       verify, and free the allocation
  stream               stream a file into pooled RAM with io.Copy and keep the
                       allocation so another process can attach to it
  read                 attach to an allocation and stream it back out with
                       io.Copy, optionally verifying its SHA-256

Examples:
  remote-memory --size 1M
  remote-memory stream --file big.bin
  remote-memory read --allocation <id> --length <bytes> --sha256 <hex>

Common flags (they follow the mode name): --server, --api-key, --ca-cert,
--node, --timeout, or NMONIT_SERVER, NMONIT_API_KEY, NMONIT_CA_CERT.
`)
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// parseSize parses "512K", "1M", "2G", "1T", or a plain byte count.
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
	if _, err := fmt.Sscanf(strings.TrimSpace(s), "%d", &value); err != nil || value == 0 {
		return 0, fmt.Errorf("invalid --size %q", input)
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
