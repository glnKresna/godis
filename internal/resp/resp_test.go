package resp

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestParse_SingleAndPipelined(t *testing.T) {
	wire := "*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n" +
		"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
	reader := bufio.NewReader(strings.NewReader(wire))

	cmd1, err := ParseRESP(reader)
	if err != nil {
		t.Fatalf("unexpected error on cmd1: %v", err)
	}
	if len(cmd1) != 2 || cmd1[0] != "ECHO" || cmd1[1] != "hello" {
		t.Fatalf("got cmd1=%v, want [ECHO hello]", cmd1)
	}

	cmd2, err := ParseRESP(reader)
	if err != nil {
		t.Fatalf("unexpected error on cmd2: %v", err)
	}
	if len(cmd2) != 3 || cmd2[0] != "SET" || cmd2[1] != "foo" || cmd2[2] != "bar" {
		t.Fatalf("got cmd2=%v, want [SET foo bar]", cmd2)
	}
}

func TestParse_ValidationErrors(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"missing array star", "PING\r\n"},
		{"bare LF without CR", "*1\n$4\r\nPING\r\n"},
		{"negative bulk length", "*1\r\n$-1\r\n"},
		{"plus sign in length", "*1\r\n$+4\r\nPING\r\n"},
		{"oversized array", "*99999999\r\n"},
		{"bad bulk terminator", "*1\r\n$4\r\nPINGXX"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReader(strings.NewReader(tc.input))
			_, err := ParseRESP(reader)
			if err == nil {
				t.Fatalf("expected error for %q, got nil", tc.input)
			}
			var protoErr ProtocolError
			if !errors.As(err, &protoErr) {
				t.Fatalf("expected ProtocolError, got %T (%v)", err, err)
			}
		})
	}
}

func TestEncode(t *testing.T) {
	cases := []struct {
		name string
		val  RespValue
		want string
	}{
		{"simple string", SimpleString("PONG"), "+PONG\r\n"},
		{"standard error", ErrResponse("unknown command"), "-ERR unknown command\r\n"},
		{"raw wrongtype error", RawError("WRONGTYPE Operation against a key holding the wrong kind of value"), "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"},
		{"integer", Integer(42), ":42\r\n"},
		{"bulk string", BulkString("bar"), "$3\r\nbar\r\n"},
		{"null bulk", NullBulk(), "$-1\r\n"},
		{"null array", NullArray(), "*-1\r\n"},
		{"bulk array", BulkArray([]string{"k1", "val"}), "*2\r\n$2\r\nk1\r\n$3\r\nval\r\n"},
		{"empty array", BulkArray(nil), "*0\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EncodeRESP(tc.val)
			if !bytes.Equal(got, []byte(tc.want)) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}