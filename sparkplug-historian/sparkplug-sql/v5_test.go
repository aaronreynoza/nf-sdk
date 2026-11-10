package main

// v5 regression tests — DGS 2026-11-10 incident: one large node's
// rebirth storm (normal_server, ~300k metadata rows) stalled ingest for
// every site on the connector.

import (
	"context"
	"fmt"
	"testing"
	"time"

	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
)

// The shared MQTT dispatch goroutine must never wait on a node's DB
// work. v4 took the node's state RWMutex on NDATA (getRecoveryID) and
// NDEATH (setState) while DDATA/DBIRTH/invalidation held it across DB
// round-trips, so a node stuck in slow DB work parked the dispatcher and
// every other site's messages backed up behind it.
func TestHandlerNotBlockedByNodeWork(t *testing.T) {
	client = fakeClient{}
	const nodeID = "v5-busy-node"

	st := &node_state{state: STATE_RECOVERING, recovery_id: "rid-1"}
	nodes_mu.Lock()
	nodes[nodeID] = st
	nodes_mu.Unlock()

	// Simulate minutes-long DB work in flight for this node.
	st.workMu.Lock()
	defer st.workMu.Unlock()

	rid := "rid-1"
	ndata := gzPayload(t, &sparkplug.Payload{Uuid: &rid})
	ndeath := gzPayload(t, &sparkplug.Payload{})

	done := make(chan struct{})
	go func() {
		messagePubHandler(nil, fakeMsg{
			topic:   "spBv1.0/" + SPARKPLUG_GROUP_ID + "/NDATA/" + nodeID,
			payload: ndata,
		})
		messagePubHandler(nil, fakeMsg{
			topic:   "spBv1.0/" + SPARKPLUG_GROUP_ID + "/NDEATH/" + nodeID,
			payload: ndeath,
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("messagePubHandler blocked behind the node's DB work (workMu) — one slow node would stall the whole fleet")
	}
	// NDATA with the matching recovery UUID marked it GOOD, then NDEATH
	// set DESYNCED — both applied without touching workMu.
	if got := st.getState(); got != STATE_DESYNCED {
		t.Errorf("state after NDATA+NDEATH = %d, want STATE_DESYNCED", got)
	}
}

func aliasRows(t *testing.T, nodeID, deviceID string) map[string]*int64 {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT metric_name, metric_alias FROM metadata
		 WHERE group_name=$1 AND node_name=$2 AND device_name=$3`,
		SPARKPLUG_GROUP_ID, nodeID, deviceID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]*int64{}
	for rows.Next() {
		var name string
		var alias *int64
		if err := rows.Scan(&name, &alias); err != nil {
			t.Fatal(err)
		}
		out[name] = alias
	}
	return out
}

func rowXmin(t *testing.T, nodeID, deviceID, metric string) string {
	t.Helper()
	var x string
	if err := pool.QueryRow(context.Background(),
		`SELECT xmin::text FROM metadata
		 WHERE group_name=$1 AND node_name=$2 AND device_name=$3 AND metric_name=$4`,
		SPARKPLUG_GROUP_ID, nodeID, deviceID, metric).Scan(&x); err != nil {
		t.Fatal(err)
	}
	return x
}

func namedMetric(name string, alias uint64, props map[string]string) *sparkplug.Payload_Metric {
	ts := uint64(1_700_000_000_000)
	m := &sparkplug.Payload_Metric{
		Name:      &name,
		Alias:     &alias,
		Timestamp: &ts,
		Value:     &sparkplug.Payload_Metric_DoubleValue{DoubleValue: 0},
	}
	if props != nil {
		ps := &sparkplug.Payload_PropertySet{}
		for k, v := range props {
			v := v
			ps.Keys = append(ps.Keys, k)
			ps.Values = append(ps.Values, &sparkplug.Payload_PropertyValue{
				Value: &sparkplug.Payload_PropertyValue_StringValue{StringValue: v},
			})
		}
		m.Properties = ps
	}
	return m
}

// A DBIRTH that reassigns an alias nulls the stale row holding it under
// another metric name, so no stale row can share an alias with a live
// one (which would double-insert DDATA). Other devices on the same node
// are untouched.
func TestDBirthResetsStaleAliases(t *testing.T) {
	const nodeID, dev, other = "v5-alias-node", "dev-a", "dev-b"
	nodes_mu.Lock()
	nodes[nodeID] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()
	topic := func(d string) []string {
		return []string{"spBv1.0", SPARKPLUG_GROUP_ID, "DBIRTH", nodeID, d}
	}

	updateAliases(topic(dev), stormPayload(1, 0, []*sparkplug.Payload_Metric{
		namedMetric("a", 1, nil), namedMetric("b", 2, nil), namedMetric("c", 3, nil),
	}))
	updateAliases(topic(other), stormPayload(1, 0, []*sparkplug.Payload_Metric{
		namedMetric("c", 3, nil),
	}))

	// Rebirth: c dropped, aliases reshuffled so c's old alias (3) is
	// reused by a.
	updateAliases(topic(dev), stormPayload(2, 0, []*sparkplug.Payload_Metric{
		namedMetric("a", 3, nil), namedMetric("b", 1, nil),
	}))

	got := aliasRows(t, nodeID, dev)
	if got["c"] != nil {
		t.Errorf("stale alias for dropped metric c = %d, want NULL", *got["c"])
	}
	if got["a"] == nil || *got["a"] != 3 || got["b"] == nil || *got["b"] != 1 {
		t.Errorf("live aliases wrong: a=%v b=%v, want a=3 b=1", got["a"], got["b"])
	}
	// Alias 3 must resolve to exactly one row on dev-a.
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM metadata WHERE group_name=$1 AND node_name=$2 AND device_name=$3 AND metric_alias=3`,
		SPARKPLUG_GROUP_ID, nodeID, dev).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("alias 3 matches %d rows on %s, want 1", n, dev)
	}
	if o := aliasRows(t, nodeID, other); o["c"] == nil || *o["c"] != 3 {
		t.Errorf("other device's alias was touched: c=%v, want 3", o["c"])
	}
}

// Identical rebirths must not rewrite metadata rows: v4 rewrote alias
// and properties for every metric on every DBIRTH (9.3 billion updates,
// 175 GB table on DGS). xmin changes iff the row was rewritten.
func TestRebirthSkipsUnchangedWrites(t *testing.T) {
	const nodeID, dev = "v5-skip-node", "dev-0"
	nodes_mu.Lock()
	nodes[nodeID] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()
	topic := []string{"spBv1.0", SPARKPLUG_GROUP_ID, "DBIRTH", nodeID, dev}

	props := map[string]string{"units": "degF", "src": "bacnet"}
	birth := func(alias uint64, p map[string]string) *sparkplug.Payload {
		return stormPayload(1, 0, []*sparkplug.Payload_Metric{namedMetric("temp", alias, p)})
	}

	updateAliases(topic, birth(7, props))
	updateMetadata(topic, birth(7, props))
	x1 := rowXmin(t, nodeID, dev, "temp")

	// Identical rebirth: no write.
	updateAliases(topic, birth(7, props))
	updateMetadata(topic, birth(7, props))
	if x2 := rowXmin(t, nodeID, dev, "temp"); x2 != x1 {
		t.Errorf("identical rebirth rewrote the metadata row (xmin %s -> %s)", x1, x2)
	}

	// Changed properties: written, and the stored value is the new one.
	changed := map[string]string{"units": "degC", "src": "bacnet"}
	updateMetadata(topic, birth(7, changed))
	var stored string
	if err := pool.QueryRow(context.Background(),
		`SELECT properties::text FROM metadata WHERE group_name=$1 AND node_name=$2 AND device_name=$3 AND metric_name='temp'`,
		SPARKPLUG_GROUP_ID, nodeID, dev).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	want, _ := marshalProperties(birth(7, changed).Metrics[0].Properties)
	if stored != string(want) {
		t.Errorf("properties not updated: got %s want %s", stored, want)
	}

	// Changed alias: written.
	x3 := rowXmin(t, nodeID, dev, "temp")
	updateAliases(topic, birth(8, changed))
	if x4 := rowXmin(t, nodeID, dev, "temp"); x4 == x3 {
		t.Error("alias change did not update the row")
	}
	if a := aliasRows(t, nodeID, dev)["temp"]; a == nil || *a != 8 {
		t.Errorf("alias = %v, want 8", a)
	}
}

// Default v5: NDEATH no longer rewrites the node's metadata.
func TestNDeathInvalidationDefaultOff(t *testing.T) {
	if ndeathInvalidate {
		t.Skip("NDEATH_INVALIDATE set in env")
	}
	const nodeID, dev = "v5-ndeath-node", "dev-0"
	nodes_mu.Lock()
	nodes[nodeID] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()
	updateAliases([]string{"spBv1.0", SPARKPLUG_GROUP_ID, "DBIRTH", nodeID, dev},
		stormPayload(1, 0, []*sparkplug.Payload_Metric{namedMetric("m", 1, nil)}))
	invalidateAliases(nodeID)
	if a := aliasRows(t, nodeID, dev)["m"]; a == nil {
		t.Error(fmt.Sprintf("alias nulled on NDEATH with NDEATH_INVALIDATE off"))
	}
}

// NF splits a large device's birth into several DBIRTH messages (500
// metrics each). A later chunk must not wipe the aliases the earlier
// chunks set — 7e9725b did, and 40 DGS devices went unmappable.
func TestChunkedDBirthKeepsEarlierChunks(t *testing.T) {
	const nodeID, dev = "v5-chunk-node", "dev-100"
	nodes_mu.Lock()
	nodes[nodeID] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()
	topic := []string{"spBv1.0", SPARKPLUG_GROUP_ID, "DBIRTH", nodeID, dev}

	birth := func() {
		updateAliases(topic, stormPayload(1, 0, []*sparkplug.Payload_Metric{
			namedMetric("p1", 1, nil), namedMetric("p2", 2, nil), namedMetric("p3", 3, nil),
		}))
		updateAliases(topic, stormPayload(1, 0, []*sparkplug.Payload_Metric{
			namedMetric("p4", 4, nil),
		}))
	}
	birth()
	birth() // rebirth, same chunking

	got := aliasRows(t, nodeID, dev)
	for name, want := range map[string]int64{"p1": 1, "p2": 2, "p3": 3, "p4": 4} {
		if got[name] == nil || *got[name] != want {
			t.Errorf("%s alias = %v, want %d (later chunk wiped earlier chunk)", name, got[name], want)
		}
	}
}
