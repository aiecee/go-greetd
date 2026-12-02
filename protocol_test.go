package greetd_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/aiecee/go-greetd"
)

func TestProtocol(t *testing.T) {
	empty := ""
	cases := []struct {
		name    string
		message any
		want    string
	}{
		{
			name:    "create session",
			message: greetd.CreateSession{Type: greetd.RequestTypeCreateSession, Username: "bob"},
			want:    `{"type":"create_session","username":"bob"}`,
		},
		{
			name:    "null auth reply",
			message: greetd.PostAuthMessageResponse{Type: greetd.RequestTypePostAuthMessageResponse},
			want:    `{"type":"post_auth_message_response","response":null}`,
		},
		{
			name:    "empty auth reply",
			message: greetd.PostAuthMessageResponse{Type: greetd.RequestTypePostAuthMessageResponse, Response: &empty},
			want:    `{"type":"post_auth_message_response","response":""}`,
		},
		{
			name: "start session with environment",
			message: greetd.StartSession{
				Type: greetd.RequestTypeStartSession,
				Cmd:  []string{"sway"},
				Env:  []string{"LANG=C"},
			},
			want: `{"type":"start_session","cmd":["sway"],"env":["LANG=C"]}`,
		},
		{
			name:    "start session without environment",
			message: greetd.StartSession{Type: greetd.RequestTypeStartSession, Cmd: []string{"sway"}},
			want:    `{"type":"start_session","cmd":["sway"]}`,
		},
		{
			name:    "cancel session",
			message: greetd.CancelSession{Type: greetd.RequestTypeCancelSession},
			want:    `{"type":"cancel_session"}`,
		},
		{
			name:    "success",
			message: greetd.Success{Type: greetd.ResponseTypeSuccess},
			want:    `{"type":"success"}`,
		},
		{
			name: "auth error",
			message: greetd.Error{
				Type:        greetd.ResponseTypeError,
				ErrorType:   greetd.ErrorTypeAuthError,
				Description: "login failed",
			},
			want: `{"type":"error","error_type":"auth_error","description":"login failed"}`,
		},
		{
			name: "auth message",
			message: greetd.AuthMessage{
				Type:            greetd.ResponseTypeAuthMessage,
				AuthMessageType: greetd.AuthMessageTypeSecret,
				AuthMessage:     "Password:",
			},
			want: `{"type":"auth_message","auth_message_type":"secret","auth_message":"Password:"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := json.Marshal(tc.message)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}

			var got, want map[string]any
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatalf("parse encoded JSON: %v", err)
			}
			if err := json.Unmarshal([]byte(tc.want), &want); err != nil {
				t.Fatalf("parse fixture JSON: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("marshal = %s, want %s", encoded, tc.want)
			}
		})
	}
}
