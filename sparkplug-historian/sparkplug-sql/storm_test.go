// Copyright (c) 2023, Normal Software Inc.
// SPDX-License-Identifier: BSD-3-Clause
//
// storm_test.go — the v4 deploy gate (INTL-33).
//
// Reproduces the production rebirth-storm failure class: 30+ nodes
// concurrently cycling NDEATH -> NBIRTH -> DBIRTH while DDATA flows
// continuously. v3 wedges under this load:
//
//   - concurrent alias invalidations and DBIRTH upsert batches acquire
//     metadata row locks in different orders -> SQLSTATE 40P01 bursts
//   - failed birth/death txns leak pool connections that sit
//     'idle in transaction (aborted)' holding locks (zombies)
//
// Gate: ZERO deadlocks in pg_stat_database, ZERO aborted/idle-in-txn
// connections, and every data point lands (directly or via WAL replay,
// which must be idempotent under conflicts).
//
// Run: go test -race -run TestRebirthStorm

package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
)

// stormSetState writes node state under the per-node lock. Deliberately
// uses struct fields (not v4 accessor methods) so this same test file
// compiles against v3 as a control run.
func stormSetState(nodeID string, st int) {
	nodes_mu.Lock()
	s := nodes[nodeID]
	nodes_mu.Unlock()
	s.mu.Lock()
	s.state = st
	s.mu.Unlock()
}

func stormPayload(ts uint64, seq uint64, metrics []*sparkplug.Payload_Metric) *sparkplug.Payload {
	return &sparkplug.Payload{Timestamp: &ts, Seq: &seq, Metrics: metrics}
}

func birthMetrics(baseTs uint64, numMetrics int) []*sparkplug.Payload_Metric {
	ms := make([]*sparkplug.Payload_Metric, 0, numMetrics)
	for i := 1; i <= numMetrics; i++ {
		alias := uint64(i)
		name := fmt.Sprintf("metric_%03d", i)
		ms = append(ms, &sparkplug.Payload_Metric{
			Name:      &name,
			Alias:     &alias,
			Timestamp: &baseTs,
			Value:     &sparkplug.Payload_Metric_DoubleValue{DoubleValue: 0},
			Properties: &sparkplug.Payload_PropertySet{
				Keys: []string{"src"},
				Values: []*sparkplug.Payload_PropertyValue{{
					Value: &sparkplug.Payload_PropertyValue_StringValue{StringValue: "storm"},
				}},
			},
		})
	}
	return ms
}

func strPtr(s string) *string { return &s }

func ddataMetrics(baseTs uint64, ts uint64, numMetrics int) []*sparkplug.Payload_Metric {
	ms := make([]*sparkplug.Payload_Metric, 0, numMetrics)
	for i := 1; i <= numMetrics; i++ {
		alias := uint64(i)
		v := float64(ts % 1000)
		ms = append(ms, &sparkplug.Payload_Metric{
			Alias:     &alias,
			Timestamp: &ts,
			Value:     &sparkplug.Payload_Metric_DoubleValue{DoubleValue: v},
		})
	}
	return ms
}

func countDeadlocks(t *testing.T) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT deadlocks FROM pg_stat_database WHERE datname = $1`,
		PGDATABASE).Scan(&n); err != nil {
		t.Fatalf("query pg_stat_database: %v", err)
	}
	return n
}

func countBackendState(t *testing.T, state string) int {
	t.Helper()
	var n int
	// Exclude this query's own backend.
	if err := pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM pg_stat_activity
		 WHERE datname = $1 AND state = $2 AND pid <> pg_backend_pid()`,
		PGDATABASE, state).Scan(&n); err != nil {
		t.Fatalf("query pg_stat_activity: %v", err)
	}
	return n
}

// waitForQuiesce polls until the connector's pool shows no active
// backends (all fire-and-forget goroutines finished) or the timeout
// expires.
func waitForQuiesce(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if countBackendState(t, "active") == 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("backends still active after timeout — storm did not settle")
}

func TestRebirthStorm(t *testing.T) {
	if testing.Short() {
		t.Skip("storm test")
	}
	const (
		numNodes   = 30
		numDevices = 2
		numMetrics = 20
		rounds     = 3
		ddataPer   = 25 // DDATA payloads per device stream
	)
	ctx := context.Background()
	jitter := func() { time.Sleep(time.Duration(rand.Intn(4)) * time.Millisecond) } // package-level rand is goroutine-safe

	nodeIDs := make([]string, numNodes)
	for i := range nodeIDs {
		nodeIDs[i] = fmt.Sprintf("storm-node-%02d", i)
	}
	deviceID := func(d int) string { return fmt.Sprintf("dev-%d", d) }
	nbTopic := func(mt, n string) []string {
		return []string{"spBv1.0", SPARKPLUG_GROUP_ID, mt, n}
	}
	devTopic := func(mt, n string, d int) []string {
		return []string{"spBv1.0", SPARKPLUG_GROUP_ID, mt, n, deviceID(d)}
	}

	nodes_mu.Lock()
	for _, n := range nodeIDs {
		nodes[n] = &node_state{state: STATE_GOOD}
	}
	nodes_mu.Unlock()

	baseTs := uint64(1_700_000_000_000) // ms; unique ranges per stream below

	// ---- Phase 1: initial births (populate metadata) ----
	for _, n := range nodeIDs {
		ts := baseTs
		createNodeConnection(nbTopic("NBIRTH", n), stormPayload(ts, 0, []*sparkplug.Payload_Metric{{
			Name:  strPtr(BD_SEQUENCE),
			Value: &sparkplug.Payload_Metric_LongValue{LongValue: 1},
		}}))
		for d := 0; d < numDevices; d++ {
			bm := birthMetrics(ts, numMetrics)
			updateAliases(devTopic("DBIRTH", n, d), stormPayload(ts, 0, bm))
			updateMetadata(devTopic("DBIRTH", n, d), stormPayload(ts, 0, bm))
		}
	}

	deadlocksBefore := countDeadlocks(t)

	// ---- Phase 2: the storm ----
	// Concurrent rebirth cycles for all nodes, with continuous DDATA.
	// DDATA streams get unique stream indices so every (metric, ts)
	// pair is globally unique (conflict-free expectations).
	var wg sync.WaitGroup
	start := make(chan struct{})

	streamIdx := 0
	for _, n := range nodeIDs {
		for d := 0; d < numDevices; d++ {
			wg.Add(1)
			go func(n string, d, sIdx int) {
				defer wg.Done()
				<-start
				for k := 0; k < ddataPer; k++ {
					ts := baseTs + uint64((sIdx*100000+k*10)*1000)
					insertData(devTopic("DDATA", n, d),
						stormPayload(ts, uint64(k+1), ddataMetrics(baseTs, ts, numMetrics)))
					jitter()
				}
			}(n, d, streamIdx)
			streamIdx++
		}
	}
	for r := 0; r < rounds; r++ {
		for _, n := range nodeIDs {
			wg.Add(1)
			go func(n string, r int) {
				defer wg.Done()
				<-start
				ts := baseTs + uint64(r+1)*1000
				// Mirror the message handler's NDEATH dispatch.
				go invalidateAliases(n) // handler fires this async
				stormSetState(n, STATE_DESYNCED)
				closeNodeConnection(nbTopic("NDEATH", n), stormPayload(ts, 0, []*sparkplug.Payload_Metric{{
					Name:  strPtr(BD_SEQUENCE),
					Value: &sparkplug.Payload_Metric_LongValue{LongValue: uint64(r + 1)},
				}}))
				jitter()
				// NBIRTH + DBIRTHs (rebirth).
				createNodeConnection(nbTopic("NBIRTH", n), stormPayload(ts, 0, []*sparkplug.Payload_Metric{{
					Name:  strPtr(BD_SEQUENCE),
					Value: &sparkplug.Payload_Metric_LongValue{LongValue: uint64(r + 2)},
				}}))
				for d := 0; d < numDevices; d++ {
					bm := birthMetrics(ts, numMetrics)
					updateAliases(devTopic("DBIRTH", n, d), stormPayload(ts, 0, bm))
					updateMetadata(devTopic("DBIRTH", n, d), stormPayload(ts, 0, bm))
				}
				stormSetState(n, STATE_GOOD)
			}(n, r)
		}
	}

	close(start)
	wg.Wait()
	waitForQuiesce(t, 120*time.Second)

	// ---- Phase 3: synchronized final round establishes a known end
	// state (no async invalidation in flight after quiesce). ----
	finalTs := baseTs + 9_000_000
	for _, n := range nodeIDs {
		invalidateAliases(n)
		for d := 0; d < numDevices; d++ {
			bm := birthMetrics(finalTs, numMetrics)
			updateAliases(devTopic("DBIRTH", n, d), stormPayload(finalTs, 0, bm))
			updateMetadata(devTopic("DBIRTH", n, d), stormPayload(finalTs, 0, bm))
		}
	}

	// ---- Assertions ----

	// 1. Zero deadlocks anywhere during the storm.
	if after := countDeadlocks(t); after != deadlocksBefore {
		t.Errorf("deadlocks during storm: before=%d after=%d — 40P01 class NOT fixed",
			deadlocksBefore, after)
	}

	// 2. Zero zombie / stuck-transaction pool connections.
	if n := countBackendState(t, "idle in transaction (aborted)"); n != 0 {
		t.Errorf("%d zombie 'idle in transaction (aborted)' backends after storm", n)
	}
	if n := countBackendState(t, "idle in transaction"); n != 0 {
		t.Errorf("%d stuck 'idle in transaction' backends after storm", n)
	}

	// 3. Alias table consistent: every storm metric re-registered by
	// the final DBIRTH round (no stale NULLs, no lost rows).
	var nullAliases, metaRows int
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM metadata WHERE node_name LIKE 'storm-%' AND metric_alias IS NULL`,
	).Scan(&nullAliases); err != nil {
		t.Fatalf("query null aliases: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM metadata WHERE node_name LIKE 'storm-%'`,
	).Scan(&metaRows); err != nil {
		t.Fatalf("query metadata: %v", err)
	}
	wantMeta := numNodes * numDevices * numMetrics
	if metaRows != wantMeta {
		t.Errorf("metadata rows: got %d, want %d", metaRows, wantMeta)
	}
	if nullAliases != 0 {
		t.Errorf("%d metadata rows have NULL alias after final births", nullAliases)
	}

	// 4. Every DDATA point lands: direct inserts plus WAL replay.
	// Replay every spooled segment (must be idempotent under
	// conflicts — the fix-4 lookup-first replay).
	root := filepath.Join(DATA_DIR, SPARKPLUG_GROUP_ID)
	spooled := 0
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() || !strings.Contains(path, "storm-") {
			return nil
		}
		if strings.HasSuffix(path, ".tooold") {
			return nil
		}
		// Split off DATA_DIR/<group>/<node>/<device>/<file>
		rel, _ := filepath.Rel(root, path)
		parts := strings.Split(rel, string(os.PathSeparator))
		if len(parts) != 3 {
			return nil
		}
		recs := readSegment(t, path)
		if len(recs) == 0 {
			return nil
		}
		spooled += len(recs)
		if rerr := insertRecoveryData(parts[0], parts[1], recs); rerr != nil {
			t.Errorf("replay %s: %v (segments must fully resolve once metadata exists)", path, rerr)
		}
		return nil
	})
	t.Logf("replayed %d spooled records", spooled)

	wantRows := numNodes * numDevices * ddataPer * numMetrics
	var gotRows int
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM metrics m
		 JOIN metadata md ON m.metric_id = md.id
		 WHERE md.node_name LIKE 'storm-%'`,
	).Scan(&gotRows); err != nil {
		t.Fatalf("query metrics: %v", err)
	}
	if gotRows != wantRows {
		t.Errorf("metrics rows: got %d, want %d (data loss under storm)", gotRows, wantRows)
	}
}

const baseTsForDirected = uint64(1_600_000_000_000)

// TestAliasInvalidationDeadlockDirected is the deterministic v3 40P01
// reproduction. Production anatomy (INTL-33): during a rebirth storm,
// alias invalidation retried for seconds while DBIRTH upsert batches
// arrived — the multi-row UPDATE and the 50-row upsert batch (one
// implicit server-side txn) locked the same metadata rows in different
// orders -> deadlock.
//
// This test recreates the interleaving exactly: a wedge txn holds one
// mid-scan metadata row briefly (the role zombies/slow txns played in
// production), invalidation starts and blocks holding a prefix of rows,
// then a DBIRTH batch locks rows in the OPPOSITE order. On v3 the two
// form a lock cycle once the wedge releases -> pg_stat_database
// deadlocks increments. On v4 the per-node state mutex serializes
// invalidation vs births, so no cycle can form.
func TestAliasInvalidationDeadlockDirected(t *testing.T) {
	if testing.Short() {
		t.Skip("directed deadlock test")
	}
	const (
		nodeID     = "dl-node"
		deviceID   = "dev-0"
		numMetrics = 50
		rounds     = 5
	)
	ctx := context.Background()

	// v5 gates NDEATH invalidation behind NDEATH_INVALIDATE (default
	// off); keep the opt-in path covered for the deadlock class.
	prev := ndeathInvalidate
	ndeathInvalidate = true
	defer func() { ndeathInvalidate = prev }()

	nodes_mu.Lock()
	nodes[nodeID] = &node_state{state: STATE_GOOD}
	nodes_mu.Unlock()

	// Aliases are REVERSED relative to metric-name order: the DBIRTH
	// upsert batch locks rows in alias order, while the invalidation
	// UPDATE scans in PK (name) order — opposite orders over the same
	// row set, the precondition for the cycle.
	mkMetrics := func(ts uint64) []*sparkplug.Payload_Metric {
		ms := make([]*sparkplug.Payload_Metric, 0, numMetrics)
		for i := 1; i <= numMetrics; i++ {
			alias := uint64(numMetrics + 1 - i)
			name := fmt.Sprintf("dl_metric_%03d", i)
			ms = append(ms, &sparkplug.Payload_Metric{
				Name:      &name,
				Alias:     &alias,
				Timestamp: &ts,
				Value:     &sparkplug.Payload_Metric_DoubleValue{DoubleValue: 0},
			})
		}
		return ms
	}
	topic := []string{"spBv1.0", SPARKPLUG_GROUP_ID, "DBIRTH", nodeID, deviceID}

	// Initial birth.
	updateAliases(topic, stormPayload(baseTsForDirected, 0, mkMetrics(baseTsForDirected)))

	deadlocksBefore := countDeadlocks(t)

	for r := 0; r < rounds; r++ {
		// Wedge: hold a mid-scan row so invalidation blocks holding a
		// prefix of the row set.
		wedge, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin wedge: %v", err)
		}
		if _, err := wedge.Exec(ctx,
			`UPDATE metadata SET last_dbirth = now()
			 WHERE group_name=$1 AND node_name=$2 AND device_name=$3 AND metric_name='dl_metric_025'`,
			SPARKPLUG_GROUP_ID, nodeID, deviceID); err != nil {
			t.Fatalf("wedge update: %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			invalidateAliases(nodeID) // v3: no per-node lock; v4: serialized
		}()
		time.Sleep(100 * time.Millisecond) // let invalidation start + block on the wedge
		go func() {
			defer wg.Done()
			ts := baseTsForDirected + uint64(r+1)*1000
			updateAliases(topic, stormPayload(ts, 0, mkMetrics(ts)))
		}()
		time.Sleep(300 * time.Millisecond) // both mid-flight
		if err := wedge.Commit(ctx); err != nil {
			t.Fatalf("wedge commit: %v", err)
		}
		wg.Wait()
	}

	if after := countDeadlocks(t); after != deadlocksBefore {
		t.Errorf("deadlocks during directed invalidation storm: before=%d after=%d — 40P01 class NOT fixed",
			deadlocksBefore, after)
	}

	// Postcondition: invalidation + all births completed -> every alias
	// registered, none NULL.
	var nullAliases int
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM metadata WHERE node_name=$1 AND metric_alias IS NULL`,
		nodeID).Scan(&nullAliases); err != nil {
		t.Fatalf("query null aliases: %v", err)
	}
	if nullAliases != 0 {
		t.Errorf("%d metadata rows with NULL alias after directed storm", nullAliases)
	}
}
