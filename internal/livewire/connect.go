// Package livewire owns the two CONNECT exchanges preceding a Live session.
// The admitted stream passes directly to the publishing and receiving holders.
package livewire

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

const (
	maxHeader   = 16 << 10
	scheme      = "KuasarNodeLive"
	clientNonce = "Kuasar-Live-Client-Nonce"
	serverNonce = "Kuasar-Live-Server-Nonce"
)

var (
	ErrProtocol  = errors.New("invalid Live exchange")
	ErrDenied    = errors.New("Live authentication denied")
	ErrClosed    = errors.New("Live publication closed")
	ErrBusy      = errors.New("Live publication unavailable")
	ErrUnreached = errors.New("Live connection not established")
)

type Request struct {
	Authority, ExportID, View, Disk string
}

func (r Request) validate() error {
	route := livesource.Route{Address: r.Authority, ExportID: r.ExportID}
	if route.Validate() != nil || r.View != "whole" && r.View != "sandbox" && r.View != "workspace" || (r.View == "workspace") != (r.Disk != "") || r.Disk != "" && !livesource.ValidDiskName(r.Disk) {
		return ErrProtocol
	}
	return nil
}

type Challenge struct {
	Request
	client, server []byte
}

func nonce() []byte { b := make([]byte, 32); rand.Read(b); return b }
func decode(s string) ([]byte, error) {
	if len(s) != 64 || s != strings.ToLower(s) {
		return nil, ErrProtocol
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, ErrProtocol
	}
	return b, nil
}
func (c Challenge) proof(secret, role string) (string, error) {
	key, err := hex.DecodeString(secret)
	if err != nil || len(key) != 32 {
		return "", ErrDenied
	}
	defer clear(key)
	mac := hmac.New(sha256.New, key)
	for _, b := range [][]byte{[]byte("kuasar/orch/live-export/v1"), []byte(role), []byte("CONNECT"), []byte(c.Authority), []byte(c.ExportID), []byte(c.View), []byte(c.Disk), c.client, c.server} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(b)))
		mac.Write(size[:])
		mac.Write(b)
	}
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func write(w io.Writer, b []byte) error {
	n, err := w.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	return nil
}

// Read one bounded HTTP header. All metadata following the 200 is read from
// the same reader. No buffered byte may be lost when a descriptor moves.
func header(r *bufio.Reader) (string, http.Header, error) {
	var line string
	h := http.Header{}
	for total := 0; total < maxHeader; {
		raw, err := r.ReadSlice('\n')
		// If the publisher's deadline elapsed before it could write a
		// status, the peer sees only a close. Never retry a partial header
		// as an unanswered request.
		if total == 0 && len(raw) == 0 && (errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)) {
			return "", nil, ErrUnreached
		}
		if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, net.ErrClosed) {
			return "", nil, err
		}
		total += len(raw)
		if err != nil || total > maxHeader || !bytes.HasSuffix(raw, []byte("\r\n")) {
			return "", nil, ErrProtocol
		}
		v := string(raw[:len(raw)-2])
		if line == "" {
			if v == "" {
				return "", nil, ErrProtocol
			}
			line = v
			continue
		}
		if v == "" {
			return line, h, nil
		}
		k, v, ok := strings.Cut(v, ":")
		if !ok || k == "" || strings.TrimSpace(k) != k || len(h.Values(k)) != 0 {
			return "", nil, ErrProtocol
		}
		h.Set(k, strings.TrimSpace(v))
	}
	return "", nil, ErrProtocol
}

func readConnect(r *bufio.Reader, again bool) (Challenge, string, error) {
	var c Challenge
	line, h, err := header(r)
	if err != nil || line != "CONNECT "+h.Get("Host")+" HTTP/1.1" || h.Get("Kuasar-Live-Version") != "1" || r.Buffered() != 0 {
		return c, "", ErrProtocol
	}
	c.Request = Request{Authority: h.Get("Host"), ExportID: h.Get("Kuasar-Live-Export"), View: h.Get("Kuasar-Live-View")}
	count := 5
	if c.View == "workspace" {
		encoded := h.Get("Kuasar-Live-Disk")
		b, e := base64.RawURLEncoding.Strict().DecodeString(encoded)
		if e != nil || base64.RawURLEncoding.EncodeToString(b) != encoded {
			return c, "", ErrProtocol
		}
		c.Disk = string(b)
		count++
	}
	c.client, err = decode(h.Get(clientNonce))
	if err != nil || c.validate() != nil {
		return c, "", ErrProtocol
	}
	if again {
		c.server, err = decode(h.Get(serverNonce))
		if err != nil || h.Get("Authorization") == "" {
			return c, "", ErrProtocol
		}
		count += 2
	}
	if len(h) != count {
		return c, "", ErrProtocol
	}
	return c, h.Get("Authorization"), nil
}

func Accept(conn net.Conn, authority string) (Challenge, error) {
	reader := bufio.NewReaderSize(conn, maxHeader)
	c, _, err := readConnect(reader, false)
	if err != nil || c.Authority != authority {
		return c, ErrProtocol
	}
	c.server = nonce()
	return c, nil
}

func (c Challenge) Authenticate(conn net.Conn, secret string) error {
	response := fmt.Sprintf("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: %s\r\nContent-Length: 0\r\n%s: %x\r\n\r\n", scheme, serverNonce, c.server)
	if err := write(conn, []byte(response)); err != nil {
		return err
	}
	again, auth, err := readConnect(bufio.NewReaderSize(conn, maxHeader), true)
	if err != nil {
		return err
	}
	expected, err := c.proof(secret, "client")
	if err != nil || again.Request != c.Request || !bytes.Equal(again.client, c.client) || !bytes.Equal(again.server, c.server) || !hmac.Equal([]byte(auth), []byte(scheme+" "+expected)) {
		return ErrDenied
	}
	return nil
}

func (c Challenge) Success(secret string, raw []byte) ([]byte, error) {
	if len(raw) > rtconfig.MaxPortableConfigBytes || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, ErrProtocol
	}
	proof, err := c.proof(secret, "server")
	if err != nil {
		return nil, err
	}
	data := []byte("HTTP/1.1 200 OK\r\nKuasar-Live-Server-Proof: " + proof + "\r\n\r\n")
	data = binary.BigEndian.AppendUint32(data, uint32(len(raw)))
	return append(data, raw...), nil
}

func Reject(conn net.Conn, code int) {
	_ = write(conn, []byte(fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", code, http.StatusText(code))))
}

func (c Challenge) send(conn net.Conn, secret string) error {
	raw := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nKuasar-Live-Version: 1\r\nKuasar-Live-Export: %s\r\nKuasar-Live-View: %s\r\n%s: %x\r\n", c.Authority, c.Authority, c.ExportID, c.View, clientNonce, c.client)
	if c.Disk != "" {
		raw += "Kuasar-Live-Disk: " + base64.RawURLEncoding.EncodeToString([]byte(c.Disk)) + "\r\n"
	}
	if c.server != nil {
		proof, err := c.proof(secret, "client")
		if err != nil {
			return err
		}
		raw += fmt.Sprintf("%s: %x\r\nAuthorization: %s %s\r\n", serverNonce, c.server, scheme, proof)
	}
	if len(raw)+2 > maxHeader {
		return ErrProtocol
	}
	return write(conn, []byte(raw+"\r\n"))
}

func readStatus(r *bufio.Reader, status string) (http.Header, error) {
	line, h, err := header(r)
	if err != nil {
		return nil, err
	}
	if line == "HTTP/1.1 "+status {
		return h, nil
	}
	switch line {
	case "HTTP/1.1 404 Not Found":
		return nil, ErrClosed
	case "HTTP/1.1 503 Service Unavailable":
		return nil, ErrBusy
	case "HTTP/1.1 403 Forbidden":
		return nil, ErrDenied
	}
	return nil, ErrProtocol
}

// Dial returns only a mutually authenticated, manifest-prefixed connection.
// The caller must compare the selected report before starting the holder.
func Dial(ctx context.Context, r Request, secret string) (*net.TCPConn, []byte, error) {
	if err := r.validate(); err != nil {
		return nil, nil, err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", r.Authority)
	if err != nil {
		return nil, nil, errors.Join(ErrUnreached, err)
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if until, ok := ctx.Deadline(); ok {
		conn.SetDeadline(until)
	}
	raw, err := exchange(conn, r, secret)
	// The socket deadline and the context's close callback can race.
	// Neither timeout has delivered an authenticated connection to a caller.
	if errors.Is(err, net.ErrClosed) && ctx.Err() != nil {
		err = ctx.Err()
	} else if errors.Is(err, os.ErrDeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	if err == nil && !stop() {
		err = ctx.Err()
	}
	if err == nil {
		err = conn.SetDeadline(time.Time{})
	}
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn.(*net.TCPConn), raw, nil
}

func exchange(conn net.Conn, r Request, secret string) ([]byte, error) {
	reader := bufio.NewReaderSize(conn, maxHeader)
	c := Challenge{Request: r, client: nonce()}
	if err := c.send(conn, secret); err != nil {
		return nil, err
	}
	h, err := readStatus(reader, "401 Unauthorized")
	if err != nil {
		return nil, err
	}
	if len(h) != 3 || h.Get("WWW-Authenticate") != scheme || h.Get("Content-Length") != "0" || reader.Buffered() != 0 {
		return nil, ErrProtocol
	}
	c.server, err = decode(h.Get(serverNonce))
	if err != nil {
		return nil, err
	}
	if err = c.send(conn, secret); err != nil {
		return nil, err
	}
	h, err = readStatus(reader, "200 OK")
	if err != nil {
		return nil, err
	}
	expected, err := c.proof(secret, "server")
	if err != nil || len(h) != 1 || !hmac.Equal([]byte(h.Get("Kuasar-Live-Server-Proof")), []byte(expected)) {
		return nil, ErrDenied
	}
	var size [4]byte
	if _, err = io.ReadFull(reader, size[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n == 0 || n > rtconfig.MaxPortableConfigBytes {
		return nil, ErrProtocol
	}
	raw := make([]byte, n)
	if _, err = io.ReadFull(reader, raw); err != nil {
		return nil, err
	}
	if reader.Buffered() != 0 || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, ErrProtocol
	}
	return raw, nil
}
