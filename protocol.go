// Package greetd defines the greetd IPC protocol messages.
package greetd

// Request is a message a greeter can send to greetd.
type Request interface {
	isRequest()
}

// RequestType identifies a message sent by a greeter to greetd.
type RequestType string

const (
	RequestTypeCreateSession           RequestType = "create_session"
	RequestTypePostAuthMessageResponse RequestType = "post_auth_message_response"
	RequestTypeStartSession            RequestType = "start_session"
	RequestTypeCancelSession           RequestType = "cancel_session"
)

// CreateSession initiates a login attempt for Username.
type CreateSession struct {
	Type     RequestType `json:"type"`
	Username string      `json:"username"`
}

// PostAuthMessageResponse answers the latest authentication message.
// A nil Response acknowledges an informational or error message.
type PostAuthMessageResponse struct {
	Type     RequestType `json:"type"`
	Response *string     `json:"response"`
}

// StartSession starts a session after authentication succeeds.
type StartSession struct {
	Type RequestType `json:"type"`
	Cmd  []string    `json:"cmd"`
	Env  []string    `json:"env,omitempty"`
}

// CancelSession abandons a session before it starts.
type CancelSession struct {
	Type RequestType `json:"type"`
}

func (CreateSession) isRequest()           {}
func (PostAuthMessageResponse) isRequest() {}
func (StartSession) isRequest()            {}
func (CancelSession) isRequest()           {}

// Response is a reply from greetd.
type Response interface {
	isResponse()
}

// ResponseType identifies a message sent by greetd to a greeter.
type ResponseType string

const (
	ResponseTypeSuccess     ResponseType = "success"
	ResponseTypeError       ResponseType = "error"
	ResponseTypeAuthMessage ResponseType = "auth_message"
)

// Success indicates that the request succeeded.
type Success struct {
	Type ResponseType `json:"type"`
}

// Error reports why a request failed.
type Error struct {
	Type        ResponseType `json:"type"`
	ErrorType   ErrorType    `json:"error_type"`
	Description string       `json:"description"`
}

// AuthMessage is a prompt or notice that the greeter must acknowledge.
type AuthMessage struct {
	Type            ResponseType    `json:"type"`
	AuthMessageType AuthMessageType `json:"auth_message_type"`
	AuthMessage     string          `json:"auth_message"`
}

func (Success) isResponse()     {}
func (Error) isResponse()       {}
func (AuthMessage) isResponse() {}

// ErrorType classifies a failed request.
type ErrorType string

const (
	ErrorTypeError     ErrorType = "error"
	ErrorTypeAuthError ErrorType = "auth_error"
)

// AuthMessageType tells the greeter how to present an authentication message.
type AuthMessageType string

const (
	AuthMessageTypeVisible AuthMessageType = "visible"
	AuthMessageTypeSecret  AuthMessageType = "secret"
	AuthMessageTypeInfo    AuthMessageType = "info"
	AuthMessageTypeError   AuthMessageType = "error"
)
