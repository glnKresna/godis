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
	maxBulkLen  = 512 * 1024 * 1024 // Redis default bulk string limit (512MB)
)

type ProtocolError string
func (e ProtocolError) Error() string { return string(e) }

func ParseRESP(r *bufio.Reader) ([]string, error) {
	line, err := readCRLFLine(r)
	if err != nil {
		return nil, err
	}

	if len(line) == 0 || line[0] != '*' {
		return nil, ProtocolError("expected '*'")
	}

	if line[1:] == "-1" {
		return nil, nil
	}

	count, err := parseStrictLength(line[1:], maxArrayLen)
	if err != nil {
		return nil, ProtocolError("invalid multibulk length")
	}
	if count == 0 {
		return nil, nil
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := readCRLFLine(r)
		if err != nil {
			return nil, err
		}

		if len(lenLine) == 0 || lenLine[0] != '$' {
			return nil, ProtocolError("expected '$'")
		}

		strLen, err := parseStrictLength(lenLine[1:], maxBulkLen)
		if err != nil {
			return nil, ProtocolError("invalid bulk length")
		}

		payload := make([]byte, strLen+2)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		if payload[strLen] != '\r' || payload[strLen+1] != '\n' {
			return nil, ProtocolError("invalid bulk string terminator")
		}

		args = append(args, string(payload[:strLen]))
	}

	return args, nil
}

func readCRLFLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(line, "\r\n") {
		return "", ProtocolError("expected CRLF line ending")
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func parseStrictLength(s string, max int) (int, error) {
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