package raft

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
)

func newTccTestFSM() *FSM {
	return &FSM{
		Node2Slot:    make(map[string][]uint32),
		Slot2Node:    make(map[uint32]string),
		Migratings:   make(map[string]*MigratingTask),
		MasterSlaves: make(map[string]*MasterSlave),
		SlaveMasters: make(map[string]string),
		Failovers:    make(map[string]*FailoverTask),
		TccDecisions: make(map[string]*TccDecision),
	}
}

// TestFSMTccDecisionLifecycle 验证 TCC 决定能通过 Raft 日志记录、查询、快照恢复与删除。
func TestFSMTccDecisionLifecycle(t *testing.T) {
	fsm := newTccTestFSM()
	decision := &TccDecision{
		ID:           "tx1",
		Commit:       true,
		Participants: []string{"1", "2"},
		Cmds: map[string][][]byte{
			"1": {[]byte("mset"), []byte("a"), []byte("1")},
			"2": {[]byte("mset"), []byte("b"), []byte("2")},
		},
		CreatedAt: 123,
	}
	entry := &LogEntry{Event: EventTccDecision, TccDecision: decision}
	data, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	fsm.Apply(&raft.Log{Data: data})
	if got := fsm.GetTccDecision("tx1"); !reflect.DeepEqual(got, decision) {
		t.Fatalf("decision mismatch: %+v", got)
	}
	if len(fsm.ListTccDecisions()) != 1 {
		t.Fatalf("expected 1 decision")
	}

	// 快照 -> 恢复
	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	buf := &bytes.Buffer{}
	if err := snapshot.Persist(&memSnapshotSink{buf}); err != nil {
		t.Fatal(err)
	}
	fsm2 := newTccTestFSM()
	if err := fsm2.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if got := fsm2.GetTccDecision("tx1"); !reflect.DeepEqual(got, decision) {
		t.Fatalf("decision lost after restore: %+v", got)
	}

	// 完成事件：删除决定
	finish := &LogEntry{Event: EventTccFinish, TccTxID: "tx1"}
	data, _ = json.Marshal(finish)
	fsm.Apply(&raft.Log{Data: data})
	if fsm.GetTccDecision("tx1") != nil {
		t.Fatalf("decision should be deleted")
	}
}

// memSnapshotSink 是测试用的内存 SnapshotSink。
type memSnapshotSink struct {
	buf *bytes.Buffer
}

func (s *memSnapshotSink) Write(p []byte) (int, error) { return s.buf.Write(p) }
func (s *memSnapshotSink) Close() error                { return nil }
func (s *memSnapshotSink) ID() string                  { return "test" }
func (s *memSnapshotSink) Cancel() error               { return nil }
