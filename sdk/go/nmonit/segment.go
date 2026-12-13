package nmonit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
)

// Compile-time proof that a Segment composes with the standard library.
var (
	_ io.Reader     = (*Segment)(nil)
	_ io.Writer     = (*Segment)(nil)
	_ io.ReaderAt   = (*Segment)(nil)
	_ io.WriterAt   = (*Segment)(nil)
	_ io.Closer     = (*Segment)(nil)
	_ io.ByteReader = (*segmentByteReader)(nil)
)

// Segment is a block of cluster memory: real pages on another machine that you
// read and write over the network.
//
// The *At methods are safe for concurrent use. Write and Read keep a cursor and
// are serialised with a mutex, so io.Copy can stream into or out of a segment.
type Segment struct {
	client *Client
	alloc  Allocation

	mu     sync.Mutex
	offset int64
	closed bool
}

// ID is the allocation ID.
func (s *Segment) ID() string { return s.alloc.ID }

// NodeID is the node holding this memory.
func (s *Segment) NodeID() string { return s.alloc.NodeID }

// Kind reports whether this is RAM or VRAM.
func (s *Segment) Kind() Kind { return s.alloc.Kind }

// Size is the segment length in bytes.
func (s *Segment) Size() int64 { return int64(s.alloc.SizeBytes) }

// GPUIndex is the device index for VRAM segments (0 for RAM).
func (s *Segment) GPUIndex() int32 { return s.alloc.GPUIndex }

// WriteAt copies p into the segment at off. It implements io.WriterAt and
// chunks large writes into several requests.
func (s *Segment) WriteAt(p []byte, off int64) (int, error) {
	if err := s.validate(off, len(p)); err != nil {
		return 0, err
	}
	return s.writeAt(context.Background(), p, off)
}

// WriteAtContext is WriteAt with an explicit context.
func (s *Segment) WriteAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := s.validate(off, len(p)); err != nil {
		return 0, err
	}
	return s.writeAt(ctx, p, off)
}

// writeAt performs the transfer. Callers must have validated the range first.
func (s *Segment) writeAt(ctx context.Context, p []byte, off int64) (int, error) {
	written := 0
	for written < len(p) {
		chunk := p[written:]
		if len(chunk) > s.client.chunkSize {
			chunk = chunk[:s.client.chunkSize]
		}
		body := map[string]any{
			"offset": off + int64(written),
			"data":   chunk,
		}
		var resp struct {
			BytesWritten uint64 `json:"bytes_written"`
		}
		path := "/api/v1/allocations/" + s.alloc.ID + "/write"
		if err := s.client.do(ctx, http.MethodPost, path, body, &resp); err != nil {
			return written, err
		}
		if int(resp.BytesWritten) != len(chunk) {
			return written, fmt.Errorf("nmonit: node accepted %d of %d bytes", resp.BytesWritten, len(chunk))
		}
		written += len(chunk)
	}
	return written, nil
}

// ReadAt copies the segment's bytes at off into p. It implements io.ReaderAt:
// a short read returns io.EOF.
func (s *Segment) ReadAt(p []byte, off int64) (int, error) {
	if err := s.validateRead(off, len(p)); err != nil {
		return 0, err
	}
	return s.readAt(context.Background(), p, off)
}

// ReadAtContext is ReadAt with an explicit context.
func (s *Segment) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := s.validateRead(off, len(p)); err != nil {
		return 0, err
	}
	return s.readAt(ctx, p, off)
}

// readAt performs the transfer. Callers must have validated the range first.
func (s *Segment) readAt(ctx context.Context, p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	read := 0
	for read < len(p) {
		want := len(p) - read
		if want > s.client.chunkSize {
			want = s.client.chunkSize
		}
		body := map[string]any{
			"offset": off + int64(read),
			"length": want,
		}
		var resp struct {
			Data []byte `json:"data"`
		}
		path := "/api/v1/allocations/" + s.alloc.ID + "/read"
		if err := s.client.do(ctx, http.MethodPost, path, body, &resp); err != nil {
			return read, err
		}
		if len(resp.Data) != want {
			copy(p[read:], resp.Data)
			return read + len(resp.Data), io.ErrUnexpectedEOF
		}
		copy(p[read:], resp.Data)
		read += want
	}
	return read, nil
}

// Write appends to the segment at its cursor, implementing io.Writer.
// It holds the cursor lock across the transfer, so sequential writes are
// ordered; the *At methods stay free for concurrent use.
func (s *Segment) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	if err := checkRange(s.offset, int64(len(p)), s.Size()); err != nil {
		return 0, err
	}
	n, err := s.writeAt(context.Background(), p, s.offset)
	s.offset += int64(n)
	return n, err
}

// Read fills p from the segment at its cursor, implementing io.Reader.
func (s *Segment) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	if s.offset >= s.Size() {
		return 0, io.EOF
	}
	// A read that runs past the end returns the bytes that exist plus EOF.
	want := int64(len(p))
	if remaining := s.Size() - s.offset; want > remaining {
		want = remaining
	}
	n, err := s.readAt(context.Background(), p[:want], s.offset)
	s.offset += int64(n)
	if err == nil && s.offset >= s.Size() {
		err = io.EOF
	}
	return n, err
}

// Seek repositions the read/write cursor (io.Seeker).
func (s *Segment) Seek(offset int64, whence int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = s.offset + offset
	case io.SeekEnd:
		next = s.Size() + offset
	default:
		return 0, fmt.Errorf("nmonit: invalid whence %d", whence)
	}
	if next < 0 {
		return 0, fmt.Errorf("%w: seek to %d", ErrOutOfRange, next)
	}
	s.offset = next
	return next, nil
}

// WriteString writes str at the current cursor.
func (s *Segment) WriteString(str string) (int, error) {
	return s.Write([]byte(str))
}

// ByteReader returns an io.ByteReader over the segment's cursor.
func (s *Segment) ByteReader() io.ByteReader { return &segmentByteReader{seg: s} }

type segmentByteReader struct {
	seg *Segment
	buf [1]byte
}

func (r *segmentByteReader) ReadByte() (byte, error) {
	if _, err := r.seg.Read(r.buf[:]); err != nil {
		return 0, err
	}
	return r.buf[0], nil
}

// Free releases the memory on the node and marks the segment closed.
func (s *Segment) Free(ctx context.Context) error {
	if s.isClosed() {
		return nil // already freed: Free is idempotent
	}
	path := "/api/v1/allocations/" + s.alloc.ID
	if err := s.client.do(ctx, http.MethodDelete, path, nil, nil); err != nil {
		return err
	}
	s.markClosed()
	return nil
}

// Close frees the segment with a background context, so `defer seg.Close()`
// works without plumbing one through.
func (s *Segment) Close() error {
	return s.Free(context.Background())
}

// Reset moves the cursor back to the start of the segment.
func (s *Segment) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offset = 0
}

func (s *Segment) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *Segment) markClosed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
}

// validate checks the lifetime and range of a write.
func (s *Segment) validate(off int64, length int) error {
	if s.isClosed() {
		return ErrClosed
	}
	return checkRange(off, int64(length), s.Size())
}

// validateRead is validate with io.ReaderAt's EOF semantics: reading past the
// end yields io.EOF instead of a range error, and reading from beyond the end
// yields no bytes.
func (s *Segment) validateRead(off int64, length int) error {
	if s.isClosed() {
		return ErrClosed
	}
	if err := checkRange(off, int64(length), s.Size()); err != nil {
		if off >= 0 && off < s.Size() {
			return io.EOF
		}
		if errors.Is(err, ErrOutOfRange) && length > 0 {
			return io.EOF
		}
		return err
	}
	return nil
}

// checkRange validates off/length against size without touching segment state.
func checkRange(off, length, size int64) error {
	if off < 0 {
		return fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	end := off + length
	if end < off || end > size {
		return fmt.Errorf("%w: %d bytes at %d exceeds size %d", ErrOutOfRange, length, off, size)
	}
	return nil
}
