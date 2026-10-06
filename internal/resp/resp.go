// Package resp implements the RESP2 subset used by Keystone commands.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

const (
	MaxArguments    = 1024
	MaxBulkBytes    = 1 << 20
	MaxCommandBytes = 4 << 20
)

// ReadCommand accepts arrays of non-null bulk strings. Bounds are checked
// before allocating a payload; protocol failures require closing the stream.
func ReadCommand(r *bufio.Reader) ([]string, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	count, err := size(line, '*')
	if err != nil || count < 1 || count > MaxArguments {
		return nil, errors.New("expected a non-empty bulk-string array")
	}
	args := make([]string, 0, count)
	total := 0
	for range count {
		line, err = readLine(r)
		if err != nil {
			return nil, fmt.Errorf("bulk header: %w", err)
		}
		n, err := size(line, '$')
		if err != nil || n < 0 || n > MaxBulkBytes {
			return nil, errors.New("invalid bulk-string length")
		}
		total += n
		if total > MaxCommandBytes {
			return nil, errors.New("command payload exceeds limit")
		}
		payload := make([]byte, n+2)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, fmt.Errorf("bulk payload: %w", err)
		}
		if payload[n] != '\r' || payload[n+1] != '\n' {
			return nil, errors.New("bulk payload must end with CRLF")
		}
		args = append(args, string(payload[:n]))
	}
	return args, nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) != 0 {
			return "", io.ErrUnexpectedEOF
		}
		return "", err
	}
	if len(line) < 2 || len(line) > 64 || line[len(line)-2] != '\r' {
		return "", errors.New("invalid protocol header")
	}
	return string(line[:len(line)-2]), nil
}

func size(line string, prefix byte) (int, error) {
	if len(line) < 2 || line[0] != prefix {
		return 0, errors.New("unexpected type")
	}
	// Reject signs and whitespace; lengths in this subset are nonnegative.
	for _, c := range line[1:] {
		if c < '0' || c > '9' {
			return 0, errors.New("invalid length")
		}
	}
	return strconv.Atoi(line[1:])
}

func Simple(w io.Writer, value string) error {
	_, err := fmt.Fprintf(w, "+%s\r\n", value)
	return err
}

func Error(w io.Writer, message string) error {
	_, err := fmt.Fprintf(w, "-ERR %s\r\n", message)
	return err
}

func Integer(w io.Writer, n int) error {
	_, err := fmt.Fprintf(w, ":%d\r\n", n)
	return err
}

func Bulk(w io.Writer, value string, exists bool) error {
	if !exists {
		_, err := io.WriteString(w, "$-1\r\n")
		return err
	}
	_, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(value), value)
	return err
}
