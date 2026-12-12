// Package cdp drives a Chromium browser over the DevTools protocol, with
// the standard library only.
//
// It exists because a scripted walkthrough of a web page has to be a real
// browser doing real clicks: a test that calls the page's own functions
// proves the functions work, not that a person can use them.
//
// The DevTools protocol runs over a WebSocket, which the standard library
// does not have, so this file has the little of RFC 6455 a client needs:
// the handshake, masked text frames out, unmasked frames in, ping and
// close. It talks only to a browser this process started on the loopback
// address, which is why there is no TLS and no permessage-deflate here.
package cdp

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// webSocket is a client connection.
type webSocket struct {
	conn    net.Conn
	reader  *bufio.Reader
	masking [4]byte
}

const acceptSalt = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// dialWebSocket opens a WebSocket to a ws:// address.
func dialWebSocket(address string, timeout time.Duration) (*webSocket, error) {
	parsed, err := url.Parse(address)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != "ws" {
		return nil, fmt.Errorf("cdp: %s is not a ws:// address", address)
	}
	conn, err := net.DialTimeout("tcp", parsed.Host, timeout)
	if err != nil {
		return nil, err
	}
	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes[:])
	path := parsed.RequestURI()
	request := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + parsed.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(request)); err != nil {
		conn.Close()
		return nil, err
	}
	reader := bufio.NewReaderSize(conn, 1<<20)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		conn.Close()
		return nil, err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusSwitchingProtocols {
		conn.Close()
		return nil, fmt.Errorf("cdp: the browser answered %s, want 101", response.Status)
	}
	sum := sha1.Sum([]byte(key + acceptSalt))
	if want := base64.StdEncoding.EncodeToString(sum[:]); !strings.EqualFold(response.Header.Get("Sec-WebSocket-Accept"), want) {
		conn.Close()
		return nil, errors.New("cdp: the browser's Sec-WebSocket-Accept does not match")
	}
	socket := &webSocket{conn: conn, reader: reader}
	if _, err := rand.Read(socket.masking[:]); err != nil {
		conn.Close()
		return nil, err
	}
	return socket, nil
}

// writeText sends one unfragmented text frame. A client must mask every
// frame it sends.
func (socket *webSocket) writeText(payload []byte) error {
	return socket.writeFrame(0x1, payload)
}

func (socket *webSocket) writeFrame(opcode byte, payload []byte) error {
	header := make([]byte, 0, 14)
	header = append(header, 0x80|opcode)
	length := len(payload)
	switch {
	case length < 126:
		header = append(header, 0x80|byte(length))
	case length < 1<<16:
		header = append(header, 0x80|126)
		header = binary.BigEndian.AppendUint16(header, uint16(length))
	default:
		header = append(header, 0x80|127)
		header = binary.BigEndian.AppendUint64(header, uint64(length))
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	header = append(header, mask[:]...)
	masked := make([]byte, length)
	for index := range payload {
		masked[index] = payload[index] ^ mask[index%4]
	}
	if _, err := socket.conn.Write(header); err != nil {
		return err
	}
	_, err := socket.conn.Write(masked)
	return err
}

// readMessage returns the next text message, answering pings and
// following continuation frames.
func (socket *webSocket) readMessage() ([]byte, error) {
	var message []byte
	for {
		final, opcode, payload, err := socket.readFrame()
		if err != nil {
			return nil, err
		}
		switch opcode {
		case 0x0, 0x1, 0x2:
			message = append(message, payload...)
			if final {
				return message, nil
			}
		case 0x8:
			return nil, io.EOF
		case 0x9:
			if err := socket.writeFrame(0xA, payload); err != nil {
				return nil, err
			}
		case 0xA:
			// a pong: nothing to do
		default:
			return nil, fmt.Errorf("cdp: the browser sent opcode %d", opcode)
		}
	}
}

func (socket *webSocket) readFrame() (final bool, opcode byte, payload []byte, err error) {
	var header [2]byte
	if _, err = io.ReadFull(socket.reader, header[:]); err != nil {
		return false, 0, nil, err
	}
	final = header[0]&0x80 != 0
	opcode = header[0] & 0x0f
	masked := header[1]&0x80 != 0
	length := uint64(header[1] & 0x7f)
	switch length {
	case 126:
		var extended [2]byte
		if _, err = io.ReadFull(socket.reader, extended[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(extended[:]))
	case 127:
		var extended [8]byte
		if _, err = io.ReadFull(socket.reader, extended[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(extended[:])
	}
	if length > 256<<20 {
		return false, 0, nil, fmt.Errorf("cdp: a frame of %d bytes is too large", length)
	}
	var mask [4]byte
	if masked {
		if _, err = io.ReadFull(socket.reader, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload = make([]byte, length)
	if _, err = io.ReadFull(socket.reader, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for index := range payload {
			payload[index] ^= mask[index%4]
		}
	}
	return final, opcode, payload, nil
}

func (socket *webSocket) close() error {
	_ = socket.writeFrame(0x8, nil)
	return socket.conn.Close()
}
