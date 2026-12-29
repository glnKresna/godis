package resp

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"strings"
)

const (
	maxArrayLen = 1_048_576         // Redis default multibulk element limit (1M)
	MaxBulkLen  = 512 * 1024 * 1024 // Redis default bulk string limit (512MB)
)

type ProtocolError string

func (e ProtocolError) Error() string { return string(e) }

func ParseRESP(r *bufio.Reader) ([]string, error) {
	args, _, err := ParseWithCount(r)
	return args, err
}

// ParseWithCount parses a single RESP array command and returns its arguments
// along with the exact number of wire bytes consumed.
func ParseWithCount(r *bufio.Reader) ([]string, int64, error) {
	line, err := ReadCRLFLine(r)
	if err != nil {
		return nil, 0, err
	}
	consumed := int64(len(line) + 2)

	if len(line) == 0 || line[0] != '*' {
		return nil, 0, ProtocolError("expected '*'")
	}

	if line[1:] == "-1" {
		return nil, consumed, nil
	}

	count, err := ParseStrictLength(line[1:], maxArrayLen)
	if err != nil {
		return nil, 0, ProtocolError("invalid multibulk length")
	}
	if count == 0 {
		return nil, consumed, nil
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := ReadCRLFLine(r)
		if err != nil {
			return nil, 0, err
		}
		consumed += int64(len(lenLine) + 2)

		if len(lenLine) == 0 || lenLine[0] != '$' {
			return nil, 0, ProtocolError("expected '$'")
		}

		strLen, err := ParseStrictLength(lenLine[1:], MaxBulkLen)
		if err != nil {
			return nil, 0, ProtocolError("invalid bulk length")
		}

		payload := make([]byte, strLen+2)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, 0, err
		}
		consumed += int64(len(payload))
		if payload[strLen] != '\r' || payload[strLen+1] != '\n' {
			return nil, 0, ProtocolError("invalid bulk string terminator")
		}

		args = append(args, string(payload[:strLen]))
	}

	return args, consumed, nil
}

func ReadCRLFLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(line, "\r\n") {
		return "", ProtocolError("expected CRLF line ending")
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func ParseStrictLength(s string, max int) (int, error) {
	if len(s) == 0 {
		return 0, errors.New("empty length")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("non-digit character")
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n > max {
		return 0, errors.New("length out of bounds")
	}
	return n, nil
}
