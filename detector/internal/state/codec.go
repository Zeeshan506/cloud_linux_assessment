package state

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"cldetector/internal/model"
)

// Record framing: len u32 LE | crc32c u32 LE | payload. Payload = type byte + fields.
const (
	recObs   byte = 'O' // path ver reason obs statAt eligibleNs   (sets pending state)
	recAck   byte = 'A' // path ver sentAtNs
	recDel   byte = 'D' // path
	recDrop  byte = 'X' // path ver
	recRecon byte = 'R' // atNs
	recHead  byte = 'H' // snapshot header: gen baseline reconNs count
	recEntry byte = 'E' // snapshot entry
	recEnd   byte = 'Z' // snapshot footer
)

const maxRecord = 16 << 20

var crcTab = crc32.MakeTable(crc32.Castagnoli)

type enc struct{ b []byte }

func (e *enc) u(v uint64)  { e.b = binary.AppendUvarint(e.b, v) }
func (e *enc) i(v int64)   { e.b = binary.AppendVarint(e.b, v) }
func (e *enc) s(v string)  { e.u(uint64(len(v))); e.b = append(e.b, v...) }
func (e *enc) f(v float64) { e.b = binary.LittleEndian.AppendUint64(e.b, math.Float64bits(v)) }
func (e *enc) bl(v bool) {
	if v {
		e.b = append(e.b, 1)
	} else {
		e.b = append(e.b, 0)
	}
}
func (e *enc) ver(v model.Version) {
	e.u(v.Dev)
	e.u(v.Ino)
	e.i(v.Size)
	e.i(v.MtimeNs)
	e.bl(v.Exec)
}

// frame appends one framed record to dst.
func frame(dst []byte, payload []byte) []byte {
	var h [8]byte
	binary.LittleEndian.PutUint32(h[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(payload, crcTab))
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

var errShort = errors.New("short record")

type dec struct {
	b   []byte
	err error
}

func (d *dec) u() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errShort
		return 0
	}
	d.b = d.b[n:]
	return v
}
func (d *dec) i() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.err = errShort
		return 0
	}
	d.b = d.b[n:]
	return v
}
func (d *dec) s() string {
	n := d.u()
	if d.err != nil || uint64(len(d.b)) < n {
		d.err = errShort
		return ""
	}
	v := string(d.b[:n])
	d.b = d.b[n:]
	return v
}
func (d *dec) f() float64 {
	if len(d.b) < 8 {
		d.err = errShort
		return 0
	}
	v := math.Float64frombits(binary.LittleEndian.Uint64(d.b))
	d.b = d.b[8:]
	return v
}
func (d *dec) bl() bool {
	if len(d.b) < 1 {
		d.err = errShort
		return false
	}
	v := d.b[0] == 1
	d.b = d.b[1:]
	return v
}
func (d *dec) ver() (v model.Version) {
	v.Dev = d.u()
	v.Ino = d.u()
	v.Size = d.i()
	v.MtimeNs = d.i()
	v.Exec = d.bl()
	return
}

// nextFrame returns the payload of the first record in b and the remaining bytes. ok=false on a
// torn or corrupt record (short header, absurd length, short payload, CRC mismatch).
func nextFrame(b []byte) (payload, rest []byte, ok bool) {
	if len(b) < 8 {
		return nil, b, false
	}
	n := binary.LittleEndian.Uint32(b[0:])
	if n == 0 || n > maxRecord || uint64(len(b)-8) < uint64(n) {
		return nil, b, false
	}
	p := b[8 : 8+n]
	if crc32.Checksum(p, crcTab) != binary.LittleEndian.Uint32(b[4:]) {
		return nil, b, false
	}
	return p, b[8+n:], true
}
