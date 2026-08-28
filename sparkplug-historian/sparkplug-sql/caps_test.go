// Copyright (c) 2023, Normal Software Inc.
// SPDX-License-Identifier: BSD-3-Clause
//
// caps_test.go — coverage for the v4 spool bounds and handler
// robustness guards (code-review Q1/Q4/Q11/Q15/S1/I1).

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
	"google.golang.org/protobuf/proto"
)

// segName formats a bucket name the way logAllMetrics does.
func segName(t time.Time) string {
	return fmt.Sprintf("%02d-%02d-%02dT%02d:00", t.Year(), t.Month(), t.Day(), t.Hour())
}

// writeSeg creates a WAL segment with n records under DATA_DIR.
func writeSeg(t *testing.T, nodeID, deviceID, bucket string, n int) string {
	t.Helper()
	dir := filepath.Join(DATA_DIR, SPARKPLUG_GROUP_ID, nodeID, deviceID)
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, bucket)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for i := 0; i < n; i++ {
		var rec record
		copy(rec.Name[:], fmt.Sprintf("m%d", i))
		rec.Ts = uint64(i+1) * 1000
		rec.Val = float64(i)
		if err := binary.Write(f, binary.LittleEndian, rec); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// TestEnforceSpoolCaps: over-cap node sheds OLDEST segments first and
// never dead-letters the live (current-hour) bucket — the I1 regression
// guard.
func TestEnforceSpoolCaps(t *testing.T) {
	defer func(old int64) { SPOOL_MAX_BYTES_PER_NODE = old }(SPOOL_MAX_BYTES_PER_NODE)
	const recSize = 52 // 36-byte name + 8 ts + 8 val
	SPOOL_MAX_BYTES_PER_NODE = 2 * recSize

	now := time.Now()
	// old1 alone is big enough to bring the node back under cap, so
	// old2 and the live bucket must both survive.
	old1 := writeSeg(t, "cap-node", "dev-0", segName(now.Add(-3*time.Hour)), 4)
	old2 := writeSeg(t, "cap-node", "dev-0", segName(now.Add(-2*time.Hour)), 1)
	live := writeSeg(t, "cap-node", "dev-0", segName(now), 1)

	enforceSpoolCaps()

	if !exists(old1 + ".tooold") {
		t.Errorf("oldest segment not dead-lettered: %s.tooold missing", old1)
	}
	if !exists(old2) {
		t.Errorf("second segment wrongly dead-lettered: %s missing", old2)
	}
	if !exists(live) || exists(live+".tooold") {
		t.Errorf("live bucket must never be dead-lettered: exists=%v tooold=%v", exists(live), exists(live+".tooold"))
	}
}

// TestRecoverFileAgeOut: segments older than SPOOL_MAX_AGE are
// dead-lettered; malformed names and the live bucket are left alone (Q4).
func TestRecoverFileAgeOut(t *testing.T) {
	defer func(old time.Duration) { SPOOL_MAX_AGE = old }(SPOOL_MAX_AGE)
	SPOOL_MAX_AGE = time.Hour

	now := time.Now()
	stale := writeSeg(t, "age-node", "dev-0", segName(now.Add(-2*time.Hour)), 1)
	live := writeSeg(t, "age-node", "dev-0", segName(now), 1)
	malformed := writeSeg(t, "age-node", "dev-0", "operator-notes.txt", 1)

	for _, p := range []string{stale, live, malformed} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := recoverFile(p, info, nil); err != nil {
			t.Fatalf("recoverFile %s: %v", p, err)
		}
	}

	if !exists(stale + ".tooold") {
		t.Errorf("stale segment not aged out: %s.tooold missing", stale)
	}
	if !exists(live) || exists(live+".tooold") || exists(live+".recovery") {
		t.Errorf("live bucket must not be replayed or dead-lettered")
	}
	if !exists(malformed) || exists(malformed+".tooold") || exists(malformed+".recovery") {
		t.Errorf("malformed filename must be skipped, not dead-lettered")
	}
}

// TestDeadLetterExpiry: .tooold files older than SPOOL_TOOOLD_KEEP are
// deleted so the dead-letter pile cannot fill the disk.
func TestDeadLetterExpiry(t *testing.T) {
	seg := writeSeg(t, "dl-node", "dev-0", segName(time.Now().Add(-200*time.Hour)), 1)
	dead := seg + ".tooold"
	if err := os.Rename(seg, dead); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-(SPOOL_TOOOLD_KEEP + time.Hour))
	if err := os.Chtimes(dead, old, old); err != nil {
		t.Fatal(err)
	}
	enforceSpoolCaps()
	if exists(dead) {
		t.Errorf("aged dead letter not deleted: %s", dead)
	}
}

// TestSpoolWatermarkDrop: below the disk-free floor, spool writes drop
// (loudly) instead of filling the disk — and the process stays alive.
func TestSpoolWatermarkDrop(t *testing.T) {
	defer func(old int) { SPOOL_DISK_MIN_FREE_PCT = old }(SPOOL_DISK_MIN_FREE_PCT)
	SPOOL_DISK_MIN_FREE_PCT = 100 // impossible: free% < 100 always

	ts := uint64(time.Now().UnixMilli())
	logAllMetrics("wm-node", "dev-0", []*sparkplug.Payload_Metric{{
		Name:      sp("x"),
		Timestamp: &ts,
		Value:     &sparkplug.Payload_Metric_DoubleValue{DoubleValue: 1},
	}}, false)

	dir := filepath.Join(DATA_DIR, SPARKPLUG_GROUP_ID, "wm-node")
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		t.Errorf("spool wrote below watermark: %v", entries)
	}
}

// ---- Handler robustness guards (Q1/Q15/S1) ----

type fakeMsg struct {
	topic   string
	payload []byte
}

func (m fakeMsg) Duplicate() bool   { return false }
func (m fakeMsg) Qos() byte         { return 0 }
func (m fakeMsg) Retained() bool    { return false }
func (m fakeMsg) Topic() string     { return m.topic }
func (m fakeMsg) MessageID() uint16 { return 0 }
func (m fakeMsg) Payload() []byte   { return m.payload }
func (m fakeMsg) Ack()              {}

// fakeClient/fakeToken neutralize trackVersions' NCMD publish — the
// handler launches trackVersions for new nodes, and the global mqtt
// client is nil in tests.
type fakeToken struct{}

func (fakeToken) Wait() bool                   { return true }
func (fakeToken) WaitTimeout(time.Duration) bool { return true }
func (fakeToken) Done() <-chan struct{}        { return nil }
func (fakeToken) Error() error                 { return errors.New("no broker in tests") }

type fakeClient struct{}

func (fakeClient) Connect() mqtt.Token { return fakeToken{} }
func (fakeClient) Disconnect(uint)     {}
func (fakeClient) IsConnected() bool   { return false }
func (fakeClient) IsConnectionOpen() bool { return false }
func (fakeClient) Publish(string, byte, bool, interface{}) mqtt.Token { return fakeToken{} }
func (fakeClient) Subscribe(string, byte, mqtt.MessageHandler) mqtt.Token {
	return fakeToken{}
}
func (fakeClient) SubscribeMultiple(map[string]byte, mqtt.MessageHandler) mqtt.Token {
	return fakeToken{}
}
func (fakeClient) Unsubscribe(...string) mqtt.Token      { return fakeToken{} }
func (fakeClient) AddRoute(string, mqtt.MessageHandler)  {}
func (fakeClient) OptionsReader() mqtt.ClientOptionsReader { return mqtt.ClientOptionsReader{} }

func gzPayload(t *testing.T, p *sparkplug.Payload) []byte {
	t.Helper()
	bin, err := proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(compress(bin))
}

func TestHandlerGuards(t *testing.T) {
	client = fakeClient{} // trackVersions publishes NCMDs; keep it inert

	empty := gzPayload(t, &sparkplug.Payload{})

	// S1: path-unsafe node_id is dropped before any state is created.
	messagePubHandler(nil, fakeMsg{
		topic:   "spBv1.0/" + SPARKPLUG_GROUP_ID + "/NDATA/../../evil",
		payload: empty,
	})
	nodes_mu.Lock()
	_, bad := nodes[".."]
	nodes_mu.Unlock()
	if bad {
		t.Error("unsafe node_id registered a node")
	}

	// Q1: 4-segment DDATA topic must not panic (v3 indexed topic[4]
	// unchecked inside insertData — process death).
	messagePubHandler(nil, fakeMsg{
		topic:   "spBv1.0/" + SPARKPLUG_GROUP_ID + "/DDATA/short-topic-node",
		payload: empty,
	})

	// Q15: a freshly-seen node starts DESYNCED, not zero-value GOOD.
	messagePubHandler(nil, fakeMsg{
		topic:   "spBv1.0/" + SPARKPLUG_GROUP_ID + "/NDATA/init-node",
		payload: empty,
	})
	nodes_mu.Lock()
	st, ok := nodes["init-node"]
	nodes_mu.Unlock()
	if !ok {
		t.Fatal("init-node not registered")
	}
	if got := st.getState(); got != STATE_DESYNCED {
		t.Errorf("fresh node state = %d, want STATE_DESYNCED (%d)", got, STATE_DESYNCED)
	}
}

// TestNilGuards: malformed payloads must not panic (Q1).
func TestNilGuards(t *testing.T) {
	// getBDSeq with a nameless metric.
	if got := getBDSeq(&sparkplug.Payload{Metrics: []*sparkplug.Payload_Metric{
		nil,
		{Value: &sparkplug.Payload_Metric_LongValue{LongValue: 7}},
	}}); got != 0 {
		t.Errorf("getBDSeq = %d, want 0 for nameless metrics", got)
	}

	// marshalProperties with nil and with Keys/Values length mismatch.
	if b, err := marshalProperties(nil); err != nil || string(b) != "{}" {
		t.Errorf("marshalProperties(nil) = %s, %v", b, err)
	}
	if _, err := marshalProperties(&sparkplug.Payload_PropertySet{
		Keys:   []string{"a", "b"},
		Values: nil,
	}); err != nil {
		t.Errorf("marshalProperties(mismatched) panicked/errored: %v", err)
	}

	// createNodeConnection with nil payload.Timestamp must return
	// without panicking or writing.
	nodes_mu.Lock()
	nodes["nil-ts-node"] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()
	tsPayload := &sparkplug.Payload{Metrics: []*sparkplug.Payload_Metric{{
		Name:  sp(BD_SEQUENCE),
		Value: &sparkplug.Payload_Metric_LongValue{LongValue: 9},
	}}}
	createNodeConnection([]string{"spBv1.0", SPARKPLUG_GROUP_ID, "NBIRTH", "nil-ts-node"}, tsPayload)
}
