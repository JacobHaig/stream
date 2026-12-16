package rowblock

import (
	"encoding/binary"
	"fmt"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// AppendBlocks appends the changes to dst as blocks of BlockChanges
// changes, each with its length prefix. It writes no file header: the
// caller writes one with AppendHeader before the first block, so that a
// file can be put together from pieces encoded apart.
func AppendBlocks(dst []byte, encoder *Encoder, changes zset.Batch[row.Row]) ([]byte, error) {
	for start := 0; start < len(changes); start += BlockChanges {
		piece := changes[start:min(start+BlockChanges, len(changes))]
		body, err := encoder.AppendBlock(encoder.scratch[:0], piece)
		encoder.scratch = body
		if err != nil {
			return dst, err
		}
		dst = binary.AppendUvarint(dst, uint64(len(body)))
		dst = append(dst, body...)
	}
	return dst, nil
}

// EachBlock calls use with each block body of data, which must start
// just after a file header. The body shares data's memory.
func EachBlock(data []byte, use func(body []byte) error) error {
	for len(data) > 0 {
		length, used := binary.Uvarint(data)
		if used <= 0 {
			return fmt.Errorf("%w: truncated block length", ErrFormat)
		}
		if length > uint64(len(data)-used) {
			return fmt.Errorf("%w: a block of %d bytes with %d left", ErrFormat, length, len(data)-used)
		}
		if err := use(data[used : used+int(length)]); err != nil {
			return err
		}
		data = data[used+int(length):]
	}
	return nil
}

// AppendFile writes a whole data file: the header and every block.
func AppendFile(dst []byte, encoder *Encoder, changes zset.Batch[row.Row]) ([]byte, error) {
	return AppendBlocks(AppendHeader(dst), encoder, changes)
}

// DecodeFile reads a whole data file written by AppendFile.
func DecodeFile(decoder *Decoder, data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	if _, err := CheckHeader(data); err != nil {
		return into, err
	}
	blocks := 0
	err := EachBlock(data[HeaderLen:], func(body []byte) error {
		blocks++
		next, err := decoder.AppendBlock(body, into)
		into = next
		return err
	})
	if err == nil && blocks == 0 {
		// A writer leaves no file at all when it has no changes, so a
		// file with a header and nothing else was cut short.
		return into, fmt.Errorf("%w: no blocks", ErrFormat)
	}
	return into, err
}

// WholeBlocks returns how many leading bytes of data are whole blocks,
// each with its length prefix: 0 when not even the first one is whole.
// A reader uses it to cut a buffer where a block ends.
func WholeBlocks(data []byte) int {
	whole := 0
	for whole < len(data) {
		length, used := binary.Uvarint(data[whole:])
		if used <= 0 || length > uint64(len(data)-whole-used) {
			return whole
		}
		whole += used + int(length)
	}
	return whole
}
