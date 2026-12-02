package greetd

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"time"
)

const (
	frameHeaderSize    = 4
	maxResponseSize    = 1 << 20
	maxPendingRequests = 2
)

// ErrBusy indicates that the client already has two outstanding requests.
var ErrBusy = errors.New("greetd: client is busy")

// Client exchanges requests with greetd over one Unix socket connection.
type Client struct {
	conn     net.Conn
	requests chan pendingRequest
	done     chan struct{}

	mu      sync.Mutex
	pending int
	closed  bool

	closeOnce sync.Once
	closeErr  error
}

// Result holds the response or error from an asynchronous request.
type Result struct {
	Response Response
	Err      error
}

type pendingRequest struct {
	ctx    context.Context
	frame  []byte
	result chan<- Result
}

// Dial connects to greetd at socketPath.
func Dial(ctx context.Context, socketPath string) (*Client, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, err
	}

	client := &Client{
		conn:     conn,
		requests: make(chan pendingRequest, maxPendingRequests),
		done:     make(chan struct{}),
	}
	go client.run()
	return client, nil
}

// DoAsync submits a request without waiting for socket I/O or queue space.
// The returned channel receives exactly one result and then closes.
func (c *Client) DoAsync(ctx context.Context, req Request) <-chan Result {
	result := make(chan Result, 1)
	frame, err := marshalRequest(req)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		err = net.ErrClosed
	} else if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		finish(result, Result{Err: err})
		return result
	}

	if c.pending == maxPendingRequests {
		finish(result, Result{Err: ErrBusy})
		return result
	}

	c.pending++
	c.requests <- pendingRequest{ctx: ctx, frame: frame, result: result}
	return result
}

// Do submits a request and waits for its result or for ctx to end.
func (c *Client) Do(ctx context.Context, req Request) (Response, error) {
	result := c.DoAsync(ctx, req)
	var outcome Result
	select {
	case outcome = <-result:
	case <-ctx.Done():
		select {
		case outcome = <-result:
		default:
			return nil, ctx.Err()
		}
	}
	return outcome.Response, outcome.Err
}

// Close closes the connection and waits for all accepted requests to resolve.
func (c *Client) Close() error {
	c.shutdown()
	<-c.done
	return c.closeErr
}

func (c *Client) shutdown() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.requests)
		c.mu.Unlock()

		c.closeErr = c.conn.Close()
	})
}

func (c *Client) run() {
	defer close(c.done)
	for req := range c.requests {
		outcome := c.execute(req)

		c.mu.Lock()
		c.pending--
		finish(req.result, outcome)
		c.mu.Unlock()
	}
}

func (c *Client) execute(req pendingRequest) Result {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return Result{Err: net.ErrClosed}
	}
	if err := req.ctx.Err(); err != nil {
		return Result{Err: err}
	}

	interrupted := make(chan struct{})
	stop := context.AfterFunc(req.ctx, func() {
		// The deadline can fail if Close has already interrupted the socket.
		_ = c.conn.SetDeadline(time.Now())
		close(interrupted)
	})
	response, err := exchange(c.conn, req.frame)
	if !stop() {
		// Wait before clearing the deadline so it cannot affect the next request.
		<-interrupted
		if errors.Is(err, os.ErrDeadlineExceeded) {
			err = req.ctx.Err()
		} else if err == nil {
			if resetErr := c.conn.SetDeadline(time.Time{}); resetErr != nil {
				c.shutdown()
			}
		}
	}
	if err != nil {
		c.shutdown()
	}

	return Result{Response: response, Err: err}
}

func finish(result chan<- Result, outcome Result) {
	result <- outcome
	close(result)
}

func marshalRequest(req Request) ([]byte, error) {
	var normalized Request
	switch request := req.(type) {
	case CreateSession:
		request.Type = RequestTypeCreateSession
		normalized = request
	case *CreateSession:
		if request != nil {
			return marshalRequest(*request)
		}
	case PostAuthMessageResponse:
		request.Type = RequestTypePostAuthMessageResponse
		normalized = request
	case *PostAuthMessageResponse:
		if request != nil {
			return marshalRequest(*request)
		}
	case StartSession:
		request.Type = RequestTypeStartSession
		normalized = request
	case *StartSession:
		if request != nil {
			return marshalRequest(*request)
		}
	case CancelSession:
		request.Type = RequestTypeCancelSession
		normalized = request
	case *CancelSession:
		if request != nil {
			return marshalRequest(*request)
		}
	}

	if normalized == nil {
		return nil, fmt.Errorf("greetd: nil or unsupported request (%T)", req)
	}

	payload, err := json.Marshal(normalized)
	if err != nil {
		return nil, errors.New("greetd: encode request JSON")
	}
	if uint64(len(payload)) > math.MaxUint32 || len(payload) > math.MaxInt-frameHeaderSize {
		return nil, errors.New("greetd: request frame is too large")
	}

	frame := make([]byte, frameHeaderSize+len(payload))
	binary.NativeEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[frameHeaderSize:], payload)
	return frame, nil
}

func exchange(conn net.Conn, frame []byte) (Response, error) {
	n, err := conn.Write(frame)
	if err != nil {
		return nil, fmt.Errorf("greetd: write request: %w", err)
	}
	if n != len(frame) {
		return nil, fmt.Errorf("greetd: write request: %w", io.ErrShortWrite)
	}

	var header [frameHeaderSize]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, fmt.Errorf("greetd: read response length: %w", err)
	}

	size := binary.NativeEndian.Uint32(header[:])
	if size == 0 || size > maxResponseSize {
		return nil, fmt.Errorf("greetd: invalid response length %d", size)
	}

	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, fmt.Errorf("greetd: read response body: %w", err)
	}

	return decodeResponse(payload)
}

func decodeResponse(payload []byte) (Response, error) {
	var envelope struct {
		Type ResponseType `json:"type"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return nil, errors.New("greetd: decode response type from JSON")
	}

	switch envelope.Type {
	case ResponseTypeSuccess:
		return Success{Type: envelope.Type}, nil
	case ResponseTypeError:
		var response Error
		if err := json.Unmarshal(payload, &response); err != nil {
			return nil, errors.New("greetd: decode error response from JSON")
		}
		return response, nil
	case ResponseTypeAuthMessage:
		var response AuthMessage
		if err := json.Unmarshal(payload, &response); err != nil {
			return nil, errors.New("greetd: decode auth message response from JSON")
		}
		return response, nil
	default:
		return nil, errors.New("greetd: unknown response type")
	}
}
