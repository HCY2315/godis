/*
 * 协议解析器（通用版，基于 io.Reader + channel）。
 * 阶段定位：解析阶段。把网络字节流解析成 redis.Reply。
 * 使用方：std 网络层、AOF 加载、集群、主从复制（凡是有 io.Reader 的地方都用它）。
 * 对比：gnet 版用另一个同目录的 parser.ParseV2（基于缓冲的同步解析）。
 * 命名：Payload 表示“一次解析的产出”，可能是 Data（成功）也可能是 Err（失败）。
 */
package parser

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/redis/protocol"
)

// Payload —— 命名含义：一次解析的载荷。Data 为成功的回复，Err 为解析错误（二选一）。
type Payload struct {
	Data redis.Reply
	Err  error
}

// ParseStream —— 用途：从 reader 持续解析，结果通过 channel 送出。
// 内部起一个 goroutine 跑 parse0，调用方用 for range 消费。
// 这是 std 版“解析与执行在不同 goroutine 协作”的体现。
func ParseStream(reader io.Reader) <-chan *Payload {
	ch := make(chan *Payload)
	go parse0(reader, ch)
	return ch
}

// ParseBytes reads data from []byte and return all replies
func ParseBytes(data []byte) ([]redis.Reply, error) {
	ch := make(chan *Payload)
	reader := bytes.NewReader(data)
	go parse0(reader, ch)
	var results []redis.Reply
	for payload := range ch {
		if payload == nil {
			return nil, errors.New("no protocol")
		}
		if payload.Err != nil {
			if payload.Err == io.EOF {
				break
			}
			return nil, payload.Err
		}
		results = append(results, payload.Data)
	}
	return results, nil
}

// ParseOne reads data from []byte and return the first payload
func ParseOne(data []byte) (redis.Reply, error) {
	ch := make(chan *Payload, 1)
	reader := bytes.NewReader(data)
	go parse0(reader, ch)
	payload := <-ch // parse0 will close the channel
	if payload == nil {
		return nil, errors.New("no protocol")
	}
	return payload.Data, payload.Err
}

// parse0 —— 核心解析循环。先按行读到 '\n'，看首字节判断 RESP 类型再分支解析。
func parse0(rawReader io.Reader, ch chan<- *Payload) {
	defer func() {
		if err := recover(); err != nil {
			logger.Error(err, string(debug.Stack()))
		}
	}()
	// 用 bufio 包一层，减少底层读次数
	reader := bufio.NewReader(rawReader)
	for {
		// 读到行尾（含 '\n'）
		line, err := reader.ReadBytes('\n')
		if err != nil {
			ch <- &Payload{Err: err}
			close(ch)
			return
		}
		length := len(line)
		if length <= 2 || line[length-2] != '\r' {
			// there are some empty lines within replication traffic, ignore this error
			//protocolError(ch, "empty line")
			continue
		}
		line = bytes.TrimSuffix(line, []byte{'\r', '\n'})
		// 按 RESP 首字节分派：+ 状态 / - 错误 / : 整数 / $ 批量串 / * 数组
		switch line[0] {
		case '+':
			content := string(line[1:])
			ch <- &Payload{
				Data: protocol.MakeStatusReply(content),
			}
			if strings.HasPrefix(content, "FULLRESYNC") {
				err = parseRDBBulkString(reader, ch)
				if err != nil {
					ch <- &Payload{Err: err}
					close(ch)
					return
				}
			}
		case '-':
			ch <- &Payload{
				Data: protocol.MakeErrReply(string(line[1:])),
			}
		case ':':
			value, err := strconv.ParseInt(string(line[1:]), 10, 64)
			if err != nil {
				protocolError(ch, "illegal number "+string(line[1:]))
				continue
			}
			ch <- &Payload{
				Data: protocol.MakeIntReply(value),
			}
		case '$':
			err = parseBulkString(line, reader, ch)
			if err != nil {
				ch <- &Payload{Err: err}
				close(ch)
				return
			}
		case '*':
			err = parseArray(line, reader, ch)
			if err != nil {
				ch <- &Payload{Err: err}
				close(ch)
				return
			}
		default:
			args := bytes.Split(line, []byte{' '})
			ch <- &Payload{
				Data: protocol.MakeMultiBulkReply(args),
			}
		}
	}
}

func parseBulkString(header []byte, reader *bufio.Reader, ch chan<- *Payload) error {
	strLen, err := strconv.ParseInt(string(header[1:]), 10, 64)
	if err != nil || strLen < -1 {
		protocolError(ch, "illegal bulk string header: "+string(header))
		return nil
	} else if strLen == -1 {
		ch <- &Payload{
			Data: protocol.MakeNullBulkReply(),
		}
		return nil
	}
	body := make([]byte, strLen+2)
	_, err = io.ReadFull(reader, body)
	if err != nil {
		return err
	}
	ch <- &Payload{
		Data: protocol.MakeBulkReply(body[:len(body)-2]),
	}
	return nil
}

// there is no CRLF between RDB and following AOF, therefore it needs to be treated differently
func parseRDBBulkString(reader *bufio.Reader, ch chan<- *Payload) error {
	header, err := reader.ReadBytes('\n')
	if err != nil {
		return errors.New("failed to read bytes")
	}
	header = bytes.TrimSuffix(header, []byte{'\r', '\n'})
	if len(header) == 0 {
		return errors.New("empty header")
	}
	strLen, err := strconv.ParseInt(string(header[1:]), 10, 64)
	if err != nil || strLen <= 0 {
		return errors.New("illegal bulk header: " + string(header))
	}
	body := make([]byte, strLen)
	_, err = io.ReadFull(reader, body)
	if err != nil {
		return err
	}
	ch <- &Payload{
		Data: protocol.MakeBulkReply(body[:len(body)]),
	}
	return nil
}

func parseArray(header []byte, reader *bufio.Reader, ch chan<- *Payload) error {
	nStrs, err := strconv.ParseInt(string(header[1:]), 10, 64)
	if err != nil || nStrs < -1 {
		protocolError(ch, "illegal array header "+string(header[1:]))
		return nil
	} else if nStrs == -1 {
		ch <- &Payload{
			Data: protocol.MakeNullMultiBulkReply(),
		}
		return nil
	} else if nStrs == 0 {
		ch <- &Payload{
			Data: protocol.MakeEmptyMultiBulkReply(),
		}
		return nil
	}
	lines := make([][]byte, 0, nStrs)
	for i := int64(0); i < nStrs; i++ {
		var line []byte
		line, err = reader.ReadBytes('\n')
		if err != nil {
			return err
		}
		length := len(line)
		if length < 4 || line[length-2] != '\r' || line[0] != '$' {
			protocolError(ch, "illegal bulk string header "+string(line))
			break
		}
		strLen, err := strconv.ParseInt(string(line[1:length-2]), 10, 64)
		if err != nil || strLen < -1 {
			protocolError(ch, "illegal bulk string length "+string(line))
			break
		} else if strLen == -1 {
			lines = append(lines, []byte{})
		} else {
			body := make([]byte, strLen+2)
			_, err := io.ReadFull(reader, body)
			if err != nil {
				return err
			}
			lines = append(lines, body[:len(body)-2])
		}
	}
	ch <- &Payload{
		Data: protocol.MakeMultiBulkReply(lines),
	}
	return nil
}

func protocolError(ch chan<- *Payload, msg string) {
	err := errors.New("protocol error: " + msg)
	ch <- &Payload{Err: err}
}

// ParseNext 从 bufio.Reader 同步解析一条客户端命令（MultiBulk）。
//
// 与 ParseStream 的区别：
//   - 不创建 goroutine、不使用 channel；
//   - 每次调用解析一条命令，适合 std 服务器「一连接一协程」模型。
//
// ParseStream 仍保留给 AOF 重放/主从复制等需要流式消费的场景。
func ParseNext(reader *bufio.Reader) *Payload {
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return &Payload{Err: err}
		}
		if len(line) <= 2 || line[len(line)-2] != '\r' {
			continue // 忽略空行
		}
		line = line[:len(line)-2]
		if len(line) == 0 {
			continue
		}
		if line[0] != '*' {
			// 兼容 inline command（空格分隔）
			args := bytes.Split(line, []byte{' '})
			return &Payload{Data: protocol.MakeMultiBulkReply(args)}
		}
		n, err := strconv.ParseInt(string(line[1:]), 10, 64)
		if err != nil || n < 0 {
			return &Payload{Err: errors.New("illegal array header: " + string(line))}
		}
		args := make([][]byte, 0, n)
		for i := int64(0); i < n; i++ {
			hdr, err := reader.ReadBytes('\n')
			if err != nil {
				return &Payload{Err: err}
			}
			if len(hdr) < 4 || hdr[len(hdr)-2] != '\r' || hdr[0] != '$' {
				return &Payload{Err: errors.New("illegal bulk string header: " + string(hdr))}
			}
			l, err := strconv.ParseInt(string(hdr[1:len(hdr)-2]), 10, 64)
			if err != nil || l < -1 {
				return &Payload{Err: errors.New("illegal bulk string length: " + string(hdr))}
			}
			if l == -1 {
				args = append(args, nil)
				continue
			}
			body := make([]byte, l+2)
			if _, err := io.ReadFull(reader, body); err != nil {
				return &Payload{Err: err}
			}
			args = append(args, body[:l])
		}
		return &Payload{Data: protocol.MakeMultiBulkReply(args)}
	}
}
