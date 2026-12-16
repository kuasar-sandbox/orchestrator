package livewire

import (
	"bufio"
	"context"
	"errors"
	"github.com/google/uuid"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestStatusCloseBeforeResponse(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want error
	}{
		{"", ErrUnreached},
		{"HTTP/1.", ErrProtocol},
		{"HTTP/1.1 200 OK\r\n", ErrProtocol},
		{"invalid\r\n\r\n", ErrProtocol},
		{"HTTP/1.1 403 Forbidden\r\n\r\n", ErrDenied},
		{"HTTP/1.1 404 Not Found\r\n\r\n", ErrClosed},
		{"HTTP/1.1 503 Service Unavailable\r\n\r\n", ErrBusy},
	} {
		if _, err := readStatus(bufio.NewReader(strings.NewReader(tc.raw)), "200 OK"); !errors.Is(err, tc.want) {
			t.Errorf("%q got %v, want %v", tc.raw, err, tc.want)
		}
	}
}

func TestAuthenticatedHandoff(t *testing.T) {
	for _, view := range []string{"workspace", "sandbox", "whole", "denied"} {
		t.Run(view, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			request := Request{Authority: listener.Addr().String(), ExportID: uuid.NewString(), View: view}
			if view == "workspace" {
				request.Disk = "工程 数据"
			}
			key, client := strings.Repeat("1", 64), strings.Repeat("1", 64)
			if view == "denied" {
				request.View = "whole"
				client = strings.Repeat("2", 64)
			}
			done := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(2 * time.Second))
				ch, err := Accept(conn, request.Authority)
				if err != nil || ch.Request != request {
					done <- ErrProtocol
					return
				}
				if err = ch.Authenticate(conn, key); err != nil {
					Reject(conn, 403)
					done <- err
					return
				}
				b, err := ch.Success(key, []byte("{}"))
				if err == nil {
					err = write(conn, b)
				}
				if err == nil {
					var raw [4]byte
					_, err = io.ReadFull(conn, raw[:])
					if string(raw[:]) != "next" {
						err = ErrProtocol
					}
				}
				done <- err
			}()
			c, b, err := Dial(ctx, request, client)
			if view == "denied" {
				if !errors.Is(err, ErrDenied) || !errors.Is(<-done, ErrDenied) {
					t.Fatal(err)
				}
				return
			}
			if err != nil || string(b) != "{}" {
				t.Fatal(err)
			}
			defer c.Close()
			if err = write(c, []byte("next")); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
