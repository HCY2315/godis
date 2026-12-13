package gnet

import (
	"bufio"
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/hdt3213/godis/database"
)

// TestPipeline 回归测试：一次写入多条命令时，服务端必须在同一个 OnTraffic
// 内全部处理并按序回复。旧实现每次 OnTraffic 只解析一条，剩余字节没有新事件
// 触发就会永久卡住（表现为客户端读超时）。
func TestPipeline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	server := NewGnetServer(database.NewStandaloneServer())
	go server.Run(addr)
	defer server.Close()
	time.Sleep(500 * time.Millisecond)

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	request := "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n"
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	total := 0
	for bytes.Count(buf[:total], []byte("+PONG\r\n")) < 3 {
		n, err := conn.Read(buf[total:])
		if err != nil {
			t.Fatalf("read failed after %d bytes: %v", total, err)
		}
		total += n
	}
	if string(buf[:total]) != "+PONG\r\n+PONG\r\n+PONG\r\n" {
		t.Fatalf("unexpected pipeline reply: %q", buf[:total])
	}
}

func TestListenAndServe(t *testing.T) {
	var err error
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Error(err)
		return
	}
	addr := listener.Addr().String()
	db := database.NewStandaloneServer()
	server := NewGnetServer(db)
	go server.Run(addr)
	time.Sleep(2 * time.Second)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Error(err)
		return
	}
	_, err = conn.Write([]byte("PING\r\n"))
	if err != nil {
		t.Error(err)
		return
	}
	bufReader := bufio.NewReader(conn)
	line, _, err := bufReader.ReadLine()
	if err != nil {
		t.Error(err)
		return
	}
	if string(line) != "+PONG" {
		t.Error("get wrong response")
		return
	}
	conn.Close()
	server.Close()
}
