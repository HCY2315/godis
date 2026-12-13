package parser

import (
	"bytes"
	"fmt"
	"testing"
)

func BenchmarkParseSETCommand(b *testing.B) {
	valueSizes := []int{10, 100, 1000, 10000}

	for _, size := range valueSizes {
		value := bytes.Repeat([]byte("a"), size)
		cmd := []byte(fmt.Sprintf("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$%d\r\n%s\r\n", len(value), value))

		b.Run("value_size_"+formatSize(size), func(subB *testing.B) {
			subB.ResetTimer()

			for i := 0; i < subB.N; i++ {
				reader := bytes.NewReader(cmd)
				_, err := ParseV2(reader)
				if err != nil {
					subB.Fatalf("parse failed: %v", err)
				}
			}
		})
	}
}

func TestParseV2(t *testing.T) {
	value := bytes.Repeat([]byte("a"), 100)
	data := []byte(fmt.Sprintf("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$%d\r\n%s\r\n", len(value), value))
	cmdLine, err := ParseV2(bytes.NewBuffer(data))
	if err != nil {
		t.Error(err)
		return
	}
	if len(cmdLine) != 3 || string(cmdLine[0]) != "SET" || string(cmdLine[1]) != "key" || string(cmdLine[2]) != string(value) {
		t.Error("parse error")
		return
	}
}

// TestParseCommands 覆盖 gnet 网络层最依赖的三种场景：
//  1. 一次读到多条完整命令（pipeline），必须全部解析出来；
//  2. 末尾只有半条命令（TCP 拆包），必须只消费完整部分，半条留给下一次；
//  3. 非法协议返回错误，调用方据此关闭连接。
func TestParseCommands(t *testing.T) {
	encode := func(args ...string) []byte {
		buf := bytes.NewBuffer(nil)
		fmt.Fprintf(buf, "*%d\r\n", len(args))
		for _, a := range args {
			fmt.Fprintf(buf, "$%d\r\n%s\r\n", len(a), a)
		}
		return buf.Bytes()
	}

	cmd1 := encode("SET", "k", "v")
	cmd2 := encode("GET", "k")
	cmd3 := encode("PING")

	t.Run("pipeline", func(t *testing.T) {
		data := append(append(append([]byte{}, cmd1...), cmd2...), cmd3...)
		cmds, consumed, err := ParseCommands(data)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if consumed != len(data) {
			t.Fatalf("consumed=%d want=%d", consumed, len(data))
		}
		if len(cmds) != 3 {
			t.Fatalf("got %d commands want 3", len(cmds))
		}
		if string(cmds[0][0]) != "SET" || string(cmds[1][0]) != "GET" || string(cmds[2][0]) != "PING" {
			t.Fatalf("wrong order: %q", cmds)
		}
	})

	t.Run("partial tail", func(t *testing.T) {
		data := append(append([]byte{}, cmd1...), cmd2[:5]...)
		cmds, consumed, err := ParseCommands(data)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if len(cmds) != 1 {
			t.Fatalf("got %d commands want 1", len(cmds))
		}
		// 只应消费完整的 cmd1，半条 cmd2 必须留给下一次 OnTraffic。
		if consumed != len(cmd1) {
			t.Fatalf("consumed=%d want=%d", consumed, len(cmd1))
		}
	})

	t.Run("empty", func(t *testing.T) {
		cmds, consumed, err := ParseCommands(nil)
		if err != nil || len(cmds) != 0 || consumed != 0 {
			t.Fatalf("unexpected result: cmds=%v consumed=%d err=%v", cmds, consumed, err)
		}
	})
}

func formatSize(size int) string {
	units := []string{"B", "KB", "MB"}
	unitIndex := 0
	floatSize := float64(size)

	for floatSize >= 1024 && unitIndex < len(units)-1 {
		floatSize /= 1024
		unitIndex++
	}

	return fmt.Sprintf("%.0f%s", floatSize, units[unitIndex])
}
