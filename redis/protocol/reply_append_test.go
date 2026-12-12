package protocol

import "testing"

// TestAppendMultiBulk 校验批量编码与 ToBytes 的字节完全一致（含 nil 参数）。
func TestAppendMultiBulk(t *testing.T) {
	cases := [][][]byte{
		{[]byte("ping")},
		{[]byte("set"), []byte("k"), []byte("v")},
		{[]byte("mset"), []byte("a"), []byte("1"), []byte("b"), []byte("2")},
		{[]byte("set"), []byte("k"), nil},
	}
	for _, args := range cases {
		prefix := []byte("PREFIX")
		got := AppendMultiBulk(append([]byte(nil), prefix...), args)
		want := MakeMultiBulkReply(args).ToBytes()
		if string(got[len(prefix):]) != string(want) {
			t.Errorf("AppendMultiBulk mismatch: got %q, want %q", got[len(prefix):], want)
		}
	}
}
