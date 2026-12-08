package table

import (
	"bufio"
	"context"
	"fmt"
	"io"

	"github.com/uhstray-io/stream/storage"
)

// writeDataFile streams the changes that encode writes into a new data file
// at path. The content is never held in memory as a whole: encode writes
// through a buffered pipe into Bucket.Put, which runs alongside. (Backends
// that need the whole body, such as S3, still read it into memory once.)
// If encode writes nothing, no file is created and the result is zero. If
// encode or the write fails, or encode panics, Put sees a read error and
// stores nothing.
func (s *store) writeDataFile(ctx context.Context, path string, encode func(*bufio.Writer) (counts, error)) (AddFile, counts, error) {
	pw := &pipePut{ctx: ctx, b: s.b, key: path}
	// If encode panics (the engine recovers panics from commits), stop Put
	// so that it stores nothing and its goroutine ends, then panic again.
	defer func() {
		if r := recover(); r != nil {
			pw.abort(fmt.Errorf("table: encoding %s panicked: %v", path, r))
			panic(r)
		}
	}()
	bw := bufio.NewWriterSize(pw, 256<<10)
	n, err := encode(bw)
	if err == nil {
		err = bw.Flush()
	}
	if err != nil {
		pw.abort(err)
		return AddFile{}, counts{}, err
	}
	if n.changes == 0 {
		pw.abort(io.ErrUnexpectedEOF) // nothing was started; this is a no-op
		return AddFile{}, counts{}, nil
	}
	size, err := pw.close()
	if err != nil {
		return AddFile{}, counts{}, s.errorf("write data file %s: %w", path, err)
	}
	return AddFile{Path: path, Rows: n.changes, Bytes: size}, n, nil
}

// pipePut is an io.Writer that starts Bucket.Put on its first Write and
// pipes everything written to it.
type pipePut struct {
	ctx  context.Context
	b    storage.Bucket
	key  string
	pw   *io.PipeWriter
	done chan error
	n    int64
}

func (p *pipePut) Write(data []byte) (int, error) {
	if p.pw == nil {
		pr, pw := io.Pipe()
		p.pw, p.done = pw, make(chan error, 1)
		go func() {
			err := p.b.Put(p.ctx, p.key, pr)
			if err == nil {
				err = io.ErrClosedPipe // Put returned: later writes must not block
			}
			pr.CloseWithError(err)
			if err == io.ErrClosedPipe {
				err = nil
			}
			p.done <- err
		}()
	}
	n, err := p.pw.Write(data)
	p.n += int64(n)
	return n, err
}

// close ends the content and waits for Put.
func (p *pipePut) close() (int64, error) {
	if p.pw == nil {
		return 0, nil
	}
	p.pw.Close()
	return p.n, <-p.done
}

// abort makes Put fail (so that it stores nothing) and waits for it.
func (p *pipePut) abort(err error) {
	if p.pw == nil {
		return
	}
	p.pw.CloseWithError(err)
	<-p.done
}
