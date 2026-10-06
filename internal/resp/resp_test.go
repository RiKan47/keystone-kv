package resp

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReadCommandBinaryAndPipeline(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("*3\r\n$3\r\nSET\r\n$0\r\n\r\n$4\r\na\x00\r\n\r\n*1\r\n$4\r\nPING\r\n"))
	for _, want := range [][]string{{"SET", "", "a\x00\r\n"}, {"PING"}} {
		got, err := ReadCommand(r)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("got %q, %v; want %q", got, err, want)
		}
	}
	if _, err := ReadCommand(r); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestRejectMalformedCommands(t *testing.T) {
	cases := []string{
		"*0\r\n", "*-1\r\n", "*1025\r\n", "*+1\r\n", "*1\n",
		"PING\r\n", "*1\r\n$-1\r\n", "*1\r\n$1048577\r\n",
		"*1\r\n$999999999999999999999999\r\n", "*1\r\n$1\r\nxXX",
		"*1\r\n$4\r\nPI", "*", strings.Repeat("1", 5000) + "\r\n",
	}
	for i, input := range cases {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			if _, err := ReadCommand(bufio.NewReader(strings.NewReader(input))); err == nil {
				t.Fatal("accepted malformed request")
			}
		})
	}
}

func TestCommandTotalLimit(t *testing.T) {
	var b bytes.Buffer
	b.WriteString("*5\r\n")
	for range 4 {
		fmt.Fprintf(&b, "$%d\r\n", MaxBulkBytes)
		b.Write(bytes.Repeat([]byte{'x'}, MaxBulkBytes))
		b.WriteString("\r\n")
	}
	b.WriteString("$1\r\nx\r\n")
	if _, err := ReadCommand(bufio.NewReader(&b)); err == nil {
		t.Fatal("accepted oversized command")
	}
}

func FuzzReadCommand(f *testing.F) {
	f.Add("*1\r\n$4\r\nPING\r\n")
	f.Add("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n")
	f.Add("*1\r\n$-1\r\n")
	f.Fuzz(func(t *testing.T, input string) {
		args, err := ReadCommand(bufio.NewReader(strings.NewReader(input)))
		if err == nil && (len(args) == 0 || len(args) > MaxArguments) {
			t.Fatalf("invalid argument count: %d", len(args))
		}
	})
}
