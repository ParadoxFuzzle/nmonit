// Package nmonit is a client for the nmonit compute fabric.
//
// It lets a program use memory that lives on another machine. A Segment is a
// reservation on a cluster node's RAM (or GPU VRAM) that you read and write
// over the network:
//
//	client, err := nmonit.New(nmonit.Config{
//		Server: "http://192.168.1.6:8080",
//		APIKey: os.Getenv("NMONIT_API_KEY"),
//	})
//	if err != nil {
//		return err
//	}
//
//	seg, err := client.AllocateRAM(ctx, 256<<20, nil)
//	if err != nil {
//		return err
//	}
//	defer seg.Close()
//
//	if _, err := seg.WriteAt([]byte("a distributed cache entry"), 0); err != nil {
//		return err
//	}
//
//	buf := make([]byte, 24)
//	if _, err := seg.ReadAt(buf, 0); err != nil {
//		return err
//	}
//
// A Segment implements io.Reader, io.Writer, io.ReaderAt and io.WriterAt, so
// io.Copy, bufio and friends work against remote memory without any extra code.
//
// The memory is real: the agent on the target node commits pages before the
// allocation is acknowledged. It is not a local pointer, so every access is a
// network round trip (chunked for large transfers) and cannot be used as swap
// or as automatic backing for another process's heap.
package nmonit
