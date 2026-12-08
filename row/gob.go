package row

import "fmt"

// GobEncode implements gob.GobEncoder: the row's canonical encoding. It lets
// operator state that holds rows be snapshotted with encoding/gob.
func (r Row) GobEncode() ([]byte, error) { return []byte(r.enc), nil }

// GobDecode implements gob.GobDecoder. It checks the encoding (see
// FromEncoding).
func (r *Row) GobDecode(b []byte) error {
	x, err := FromEncoding(string(b))
	if err != nil {
		return err
	}
	*r = x
	return nil
}

// GobEncode implements gob.GobEncoder: the encoding of a row holding only v.
func (v Value) GobEncode() ([]byte, error) { return []byte(Make(v).enc), nil }

// GobDecode implements gob.GobDecoder.
func (v *Value) GobDecode(b []byte) error {
	r, err := FromEncoding(string(b))
	if err != nil {
		return err
	}
	if r.Len() > 1 {
		return fmt.Errorf("%w: a value has %d columns", ErrEncoding, r.Len())
	}
	*v = r.Get(0)
	return nil
}
