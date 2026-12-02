package greetd_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/aiecee/go-greetd"
)

const (
	cancelSessionRequest = `{"type":"cancel_session"}`
	successResponse      = `{"type":"success"}`
)

func TestClientExchangesOnOneSocket(t *testing.T) {
	ctx, client, conn := connectClient(t)
	request := &greetd.CreateSession{Type: greetd.RequestTypeCancelSession, Username: "bob"}
	first := client.DoAsync(ctx, request)
	expectRequest(t, conn, `{"type":"create_session","username":"bob"}`)
	if request.Type != greetd.RequestTypeCancelSession {
		t.Errorf("request type was mutated to %q", request.Type)
	}

	frame := responseFrame(`{"type":"error","error_type":"auth_error","description":"login failed"}`)
	for _, chunk := range [][]byte{frame[:2], frame[2:4], frame[4:10], frame[10:]} {
		writeResponse(t, conn, chunk)
	}

	second := make(chan greetd.Result, 1)
	go func() {
		response, err := client.Do(ctx, greetd.CancelSession{})
		second <- greetd.Result{Response: response, Err: err}
	}()
	expectRequest(t, conn, cancelSessionRequest)
	writeResponse(t, conn, responseFrame(successResponse))
	select {
	case result := <-second:
		expectResult(t, result, greetd.Success{Type: greetd.ResponseTypeSuccess}, nil)
	case <-ctx.Done():
		t.Fatal("timed out waiting for synchronous result")
	}

	expectResult(t, receiveResult(t, ctx, first), greetd.Error{
		Type:        greetd.ResponseTypeError,
		ErrorType:   greetd.ErrorTypeAuthError,
		Description: "login failed",
	}, nil)
}

func TestClientQueue(t *testing.T) {
	ctx, client, conn := connectClient(t)
	active := client.DoAsync(ctx, greetd.CreateSession{Username: "active"})
	expectRequest(t, conn, `{"type":"create_session","username":"active"}`)

	queuedCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	queued := client.DoAsync(queuedCtx, greetd.CreateSession{Username: "queued"})
	busy := client.DoAsync(ctx, greetd.CancelSession{})
	expectResult(t, receiveResult(t, ctx, busy), nil, greetd.ErrBusy)

	cancel()
	writeResponse(t, conn, responseFrame(`{"type":"auth_message","auth_message_type":"secret","auth_message":"Password:"}`))
	expectResult(t, receiveResult(t, ctx, queued), nil, context.Canceled)

	later := client.DoAsync(ctx, greetd.CancelSession{})
	expectRequest(t, conn, cancelSessionRequest)
	writeResponse(t, conn, responseFrame(successResponse))
	expectResult(t, receiveResult(t, ctx, later), greetd.Success{Type: greetd.ResponseTypeSuccess}, nil)
	expectResult(t, receiveResult(t, ctx, active), greetd.AuthMessage{
		Type:            greetd.ResponseTypeAuthMessage,
		AuthMessageType: greetd.AuthMessageTypeSecret,
		AuthMessage:     "Password:",
	}, nil)
}

func TestClientStopsBlockedExchange(t *testing.T) {
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			ctx, client, conn := connectClient(t)
			activeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			active := client.DoAsync(activeCtx, greetd.CancelSession{})
			expectRequest(t, conn, cancelSessionRequest)
			queued := client.DoAsync(ctx, greetd.CreateSession{Username: "queued"})

			activeErr := net.ErrClosed
			if action == "cancel" {
				cancel()
				activeErr = context.Canceled
			} else {
				closed := make(chan error, 1)
				go func() { closed <- client.Close() }()
				select {
				case err := <-closed:
					if err != nil {
						t.Fatalf("close client: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("timed out closing client")
				}
			}

			expectResult(t, receiveResult(t, ctx, active), nil, activeErr)
			expectResult(t, receiveResult(t, ctx, queued), nil, net.ErrClosed)
			expectResult(t, receiveResult(t, ctx, client.DoAsync(ctx, greetd.CancelSession{})), nil, net.ErrClosed)
			expectSocketClosed(t, conn)
		})
	}
}

func TestClientRejectsBadResponses(t *testing.T) {
	oversize := binary.NativeEndian.AppendUint32(nil, 1<<20+1)
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{name: "malformed", frame: responseFrame(`{"type":`)},
		{name: "oversize", frame: oversize},
		{name: "truncated", frame: responseFrame(successResponse)[:6]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, client, conn := connectClient(t)
			result := client.DoAsync(ctx, greetd.CancelSession{})
			expectRequest(t, conn, cancelSessionRequest)
			writeResponse(t, conn, tc.frame)
			if tc.name == "truncated" {
				if err := conn.CloseWrite(); err != nil {
					t.Fatalf("close server write side: %v", err)
				}
			}

			outcome := receiveResult(t, ctx, result)
			if outcome.Response != nil || outcome.Err == nil || ctx.Err() != nil {
				t.Fatalf("bad frame returned %+v, want a client error", outcome)
			}

			expectResult(t, receiveResult(t, ctx, client.DoAsync(ctx, greetd.CancelSession{})), nil, net.ErrClosed)
			expectSocketClosed(t, conn)
		})
	}
}

func connectClient(t *testing.T) (context.Context, *greetd.Client, *net.UnixConn) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "greetd.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("listen on test socket: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	deadline := time.Now().Add(5 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	t.Cleanup(cancel)
	client, err := greetd.Dial(ctx, path)
	if err != nil {
		t.Fatalf("dial test socket: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatalf("set listener deadline: %v", err)
	}
	conn, err := listener.AcceptUnix()
	if err != nil {
		t.Fatalf("accept client: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatalf("set server deadline: %v", err)
	}

	return ctx, client, conn
}

func expectRequest(t *testing.T, conn *net.UnixConn, want string) {
	t.Helper()
	var size uint32
	if err := binary.Read(conn, binary.NativeEndian, &size); err != nil {
		t.Fatalf("read request length: %v", err)
	}
	if size > 4096 {
		t.Fatalf("unexpected request length %d", size)
	}

	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatalf("read request body: %v", err)
	}

	var got, expected map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("decode request JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatalf("decode expected request JSON: %v", err)
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("request = %s, want %s", payload, want)
	}
}

func responseFrame(payload string) []byte {
	return append(binary.NativeEndian.AppendUint32(nil, uint32(len(payload))), payload...)
}

func writeResponse(t *testing.T, conn *net.UnixConn, frame []byte) {
	t.Helper()
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write response: %v", err)
	}
}

func receiveResult(t *testing.T, ctx context.Context, results <-chan greetd.Result) greetd.Result {
	t.Helper()
	var result greetd.Result
	select {
	case outcome, ok := <-results:
		if !ok {
			t.Fatal("result channel closed without a result")
		}
		result = outcome
	case <-ctx.Done():
		t.Fatal("timed out receiving result")
	}

	select {
	case _, ok := <-results:
		if ok {
			t.Fatal("result channel delivered a second result")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for result channel to close")
	}

	return result
}

func expectResult(t *testing.T, result greetd.Result, response greetd.Response, err error) {
	t.Helper()
	if !reflect.DeepEqual(result.Response, response) || !errors.Is(result.Err, err) {
		t.Errorf("result = (%+v, %v), want (%+v, %v)", result.Response, result.Err, response, err)
	}
}

func expectSocketClosed(t *testing.T, conn *net.UnixConn) {
	t.Helper()
	var buf [1]byte
	if n, err := conn.Read(buf[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after shutdown = (%d, %v), want EOF", n, err)
	}
}
