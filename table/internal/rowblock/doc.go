// Package rowblock is the binary block format of every data file of a
// table: format version 2. Version 1 was the JSON Lines format of package
// table, which no build reads any more. A typed table stores each of its
// rows here as one Bytes value, the JSON encoding of the user's row.
//
// # Why
//
// Version 1 spends most of a data file on the same few bytes over and
// over: the field names of every line, the brackets around every row, a
// decimal digit for every digit of every integer, and quotes around
// every string. A narrow row of four integers costs about 41 bytes in
// version 1 and about 6 here.
//
// # Shape of a file
//
//	magic     4 bytes   "\x00SRB"
//	version   1 byte    2
//	blocks    until the end of the file, each:
//	            uvarint  the length of the block body
//	            body     that many bytes
//
// A block holds a fixed number of changes (BlockChanges), so the bytes
// of a file depend only on the changes in it, never on GOMAXPROCS or on
// how the writer was scheduled. Blocks are independent: a reader can
// decode them in any order, and in parallel, and still hand them on in
// file order.
//
// # Shape of a block
//
// A block is columnar. The changes come in as rows, and the block stores
// one section per column, so values of the same kind sit together and can
// be coded as a group.
//
//	uvarint  changes       the number of changes in the block
//	uvarint  columns       the widest row's column count
//	byte     weight mode   0: every weight is +1, nothing follows
//	                       1: one zigzag varint per change follows
//	then one section per column, in column order.
//
// A column section starts with the kinds of its values:
//
//	byte 0  every value has one kind:   the kind follows, as one byte
//	byte 1  one kind or NULL:           the kind follows, then a bitmap
//	                                    of ceil(changes/8) bytes, lowest
//	                                    bit first, a set bit meaning the
//	                                    value is there
//	byte 2  mixed kinds:                one kind byte per change
//
// Then the payload of the values that are there, in change order. With
// one kind (modes 0 and 1) the whole group is coded together:
//
//	Null                  nothing
//	Bool                  a bitmap, ceil(present/8) bytes
//	Int, Timestamp, Date  a mode byte, then
//	                        0: one zigzag varint per value
//	                        1: the first value as a zigzag varint, then
//	                           the difference from the value before, as a
//	                           zigzag varint (wrapping, so every int64
//	                           round trips)
//	Float                 8 bytes per value, little-endian, the canonical
//	                      bits row.Value already stores
//	String, Bytes,        a mode byte, then
//	Decimal                 0: per value a uvarint length and the bytes
//	                        1: a dictionary: a uvarint count, then each
//	                           distinct value once as a uvarint length
//	                           and its bytes, in the order they first
//	                           appear, then one uvarint index per value
//
// With mixed kinds (mode 2) each value is written on its own in change
// order, in the one-value form of its kind: a byte for Bool, a zigzag
// varint for Int, Timestamp and Date, 8 bytes for Float, and a uvarint
// length with the bytes for String, Bytes and Decimal.
//
// The bytes of a Decimal are its payload in an encoded row (see row.Row):
// a byte of scale and the unscaled number in two's complement,
// little-endian, in the fewest bytes. Kind 8, Decimal, came after the
// first files of version 2 were written; a reader that does not know it
// refuses the file with ErrFormat rather than misreading it.
//
// Every choice above — the weight mode, each kind mode, the integer mode
// and the string mode — is decided from the values alone, by size, with
// the lower-numbered mode winning a tie. So one batch of changes has
// exactly one encoding, whatever machine writes it.
package rowblock
