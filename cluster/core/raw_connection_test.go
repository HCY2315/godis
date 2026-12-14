package core

import (
	"bufio"
	"bytes"
	"testing"
)

func TestReadRawReply(t *testing.T) {
	cases := []string{
		"+OK\r\n",
		"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
		":42\r\n",
		"$5\r\nhello\r\n",
		"$-1\r\n",
		"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
		"*2\r\n*2\r\n$3\r\nlng\r\n$3\r\ndeg\r\n*2\r\n$1\r\nx\r\n$1\r\ny\r\n",
		"*-1\r\n",
		"*2\r\n$5\r\nhello\r\n*2\r\n:1\r\n$-1\r\n",
	}
	for _, want := range cases {
		br := bufio.NewReaderSize(bytes.NewBufferString(want), 64)
		got, err := readRawReply(br)
		if err != nil {
			t.Fatalf("read %q: %v", want, err)
		}
		if string(got) != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}

func TestReadRawReplyIncomplete(t *testing.T) {
	br := bufio.NewReaderSize(bytes.NewBufferString("$5\r\nhel"), 64)
	if _, err := readRawReply(br); err == nil {
		t.Fatal("short bulk should return error")
	}
}
