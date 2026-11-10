// Copyright (c) 2023, Normal Software Inc.
// All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are met:
//
// 1. Redistributions of source code must retain the above copyright notice,
//    this list of conditions and the following disclaimer.
// 2. Redistributions in binary form must reproduce the above copyright
//    notice, this list of conditions and the following disclaimer in the
//    documentation and/or other materials provided with the distribution.
// 3. Neither the name of Normal Software Inc. nor the names of its
//    contributors may be used to endorse or promote products derived from
//    this software without specific prior written permission.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
// AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
// IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
// ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
// LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
// CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
// SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
// INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
// CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
// ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
// POSSIBILITY OF SUCH DAMAGE.

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/proto"
)

// ---- env helpers ----

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		switch strings.ToLower(v) {
		case "true", "1":
			return true
		case "false", "0":
			return false
		}
	}
	return fallback
}

// ---- MQTT TLS helpers ----

var (
	mqttCertFile = getEnv("MQTT_CERTFILE", "")
	mqttKeyFile  = getEnv("MQTT_KEYFILE", "")
	mqttCAFile   = getEnv("MQTT_CAFILE", "")
	mqttSkipVerify = getEnvBool("MQTT_SKIP_VERIFY", true)
)

func makeMQTTTLSConfig() *tls.Config {
	cer := tls.Certificate{}
	var err error
	if mqttCertFile != "" && mqttKeyFile != "" {
		cer, err = tls.LoadX509KeyPair(mqttCertFile, mqttKeyFile)
		if err != nil {
			log.Fatal().Err(err).Msg("Error loading client certificate")
		}
	}
	certpool := x509.NewCertPool()
	if mqttCAFile != "" {
		ca, err := ioutil.ReadFile(filepath.Clean(mqttCAFile))
		if err != nil {
			log.Fatal().Err(err).Msg("Error loading CA")
		}
		certpool.AppendCertsFromPEM(ca)
	}
	return &tls.Config{
		Certificates:       []tls.Certificate{cer},
		RootCAs:            certpool,
		ClientAuth:         tls.NoClientCert,
		InsecureSkipVerify: mqttSkipVerify,
	}
}

// ---- Sparkplug payload helpers ----

func compress(in []byte) string {
	buf := bytes.Buffer{}
	gw := gzip.NewWriter(&buf)
	gw.Write(in)
	gw.Close()
	return buf.String()
}

func unmarshalSparkplug(enc []byte, payloadFormat string) (*sparkplug.Payload, error) {
	payload := sparkplug.Payload{}
	if payloadFormat == "json+gzip" || payloadFormat == "proto+gzip" {
		buf := bytes.NewBuffer(enc)
		gr, err := gzip.NewReader(buf)
		if err != nil {
			return &payload, err
		}
		defer gr.Close()
		enc, err = ioutil.ReadAll(gr)
		if err != nil {
			return &payload, err
		}
	}
	if err := proto.Unmarshal(enc, &payload); err != nil {
		return &payload, err
	}
	return &payload, nil
}

// ---- config ----

var (
	NAMESPACE          = "spBv1.0"
	SPARKPLUG_GROUP_ID = getEnv("SPARKPLUG_GROUP_ID", "normalgw")
	MQTT_BROKER        = getEnv("MQTT_BROKER", "LOCALHOST")
	MQTT_PORT          = getEnvInt("MQTT_PORT", 1883)
	MQTT_CLIENT_ID     = getEnv("MQTT_CLIENT_ID", "sparkplug_historian")
	MQTT_USERNAME      = getEnv("MQTT_USERNAME", "")
	MQTT_PASSWORD      = getEnv("MQTT_PASSWORD", "")

	PGHOST     = getEnv("PGHOST", "localhost")
	PGUSER     = getEnv("PGUSER", "postgres")
	PGPASSWORD = getEnv("PGPASSWORD", "password")
	PGPORT     = getEnvInt("PGPORT", 5432)
	PGDATABASE = getEnv("PGDATABASE", "postgres")
	PGSCHEMA   = getEnv("PGSCHEMA", "public")

	PAYLOAD_FORMAT = getEnv("PAYLOAD_FORMAT", "proto+gzip")
	PGMAXCONNS     = getEnvInt("PGMAXCONNS", 30)

	debug = getEnvBool("DEBUG", false)

	db_timeout = getEnvInt("DB_TIMEOUT_SEC", 60)
)

func dbCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Duration(db_timeout)*time.Second)
}

// retryableDBErr classifies transient Postgres failures worth retrying
// before spooling. v3 spooled on the FIRST failure and flipped the node
// to RECOVERING — under rebirth storms (deadlock bursts) and slow-DB
// afternoons (context deadline cascades) that single-strike policy was
// the spool-amplification and state-churn engine.
func retryableDBErr(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40P01", // deadlock_detected
			"55P03", // lock_not_available
			"40001", // serialization_failure
			"53300": // too_many_connections
			return true
		}
		return false
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// withDBRetry runs fn, retrying retryable failures with capped backoff.
// Non-retryable errors (constraint violations, bad SQL) return on the
// first strike. fn must create its own dbCtx per attempt.
func withDBRetry(op string, fn func() error) error {
	maxAttempts := getEnvInt("DB_WRITE_MAX_ATTEMPTS", 4)
	backoff := 200 * time.Millisecond
	var err error
	for attempt := 1; ; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		if attempt >= maxAttempts || !retryableDBErr(err) {
			return err
		}
		log.Warn().Err(err).
			Str("op", op).
			Int("attempt", attempt).
			Dur("backoff", backoff).
			Msg("Transient DB error; retrying")
		time.Sleep(backoff)
		backoff *= 2
		if backoff > 5*time.Second {
			backoff = 5 * time.Second
		}
	}
}

var pool *pgxpool.Pool
var client mqtt.Client

const (
	MQTT_DISCONNECTED = iota
	MQTT_CONNECTED    = iota
)

const (
	STATE_GOOD       = iota
	STATE_RECOVERING = iota
	STATE_DESYNCED   = iota
)
const (
	INITIAL_NODE_STATE = STATE_DESYNCED
)

const (
	BD_SEQUENCE   = "bdSeq"
	SQL_BATCH_MAX = 50
)

var NoResults = errors.New("no result")

type node_state struct {
	// mu guards ONLY the scalar fields below and is never held across
	// DB or network I/O. The MQTT dispatch goroutine (shared by every
	// node) takes it on NDATA/NDEATH, so holding it for a DB round-trip
	// stalls ingest for the whole fleet — v4 did exactly that during
	// the 2026-11-10 normal_server rebirth storm.
	mu sync.RWMutex
	// workMu serializes this node's DB work: DBIRTH alias/metadata
	// upserts, DDATA inserts and alias invalidation. It may be held for
	// a long time; nothing on the MQTT dispatch path may take it.
	workMu               sync.Mutex
	state                int
	lgsn                 uint64
	recovery_id          string
	epoch_hdata_received bool
	// invMu single-flights alias invalidation per node: concurrent
	// NDEATHs coalesce onto one in-flight pass instead of stacking up
	// goroutines that deadlock each other in Postgres.
	invMu sync.Mutex
}

var nodes map[string]*node_state
var nodes_mu sync.Mutex
var alias_mu sync.Mutex
var aliases map[string]string

// Locked accessors for cross-goroutine node_state access. v3 mutated
// these fields unlocked from the MQTT handler and under a mere RLock in
// insertData — benign in the steady state, undefined behavior under
// storm fan-in.
func (s *node_state) getState() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

func (s *node_state) setState(st int) {
	s.mu.Lock()
	s.state = st
	s.mu.Unlock()
}

func (s *node_state) getLgsn() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lgsn
}

func (s *node_state) setLgsn(lgsn uint64) {
	s.mu.Lock()
	s.lgsn = lgsn
	s.mu.Unlock()
}

func (s *node_state) getRecoveryID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.recovery_id
}

func (s *node_state) setRecoveryID(id string) {
	s.mu.Lock()
	s.recovery_id = id
	s.mu.Unlock()
}

func (s *node_state) hdataReceived() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch_hdata_received
}

func (s *node_state) setHdataReceived(v bool) {
	s.mu.Lock()
	s.epoch_hdata_received = v
	s.mu.Unlock()
}

func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

func makeDbConfig() *pgxpool.Config {
	cfg, err := pgxpool.ParseConfig(fmt.Sprintf("postgres://%s:%s@%s:%d/%s?pool_max_conns=%d",
		PGUSER, PGPASSWORD, PGHOST, PGPORT, PGDATABASE, PGMAXCONNS))
	if err != nil {
		log.Fatal().Err(err).Msg("Error parsing database config")
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = PGSCHEMA
	return cfg
}

func updateAliases(topic []string, msg *sparkplug.Payload) {
	node_id := topic[3]
	device_id := topic[4]

	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()

	state.workMu.Lock()
	defer state.workMu.Unlock()

	if msg.Metrics == nil {
		return
	}

	log.Info().
		Str("node_id", node_id).
		Str("device_id", device_id).
		Int("metrics", len(msg.Metrics)).
		Msg("DBIRTH: Updating aliases")

	// Alias collisions are resolved per DBIRTH message, scoped to the
	// aliases this message (re)assigns: any row on this device holding
	// one of these aliases under a DIFFERENT metric name is nulled, so
	// no stale row can share an alias with a live one (which would
	// double-insert DDATA). Rows holding other aliases are untouched.
	//
	// It must NOT null "every alias not in this message": NF splits a
	// large device's birth across several DBIRTH messages (chunks of
	// 500 metrics), so each message is only part of the device's set.
	// v5 @7e9725b did that and every later chunk wiped the earlier
	// chunks' aliases (DGS 2026-11-10: 40 devices on 15 nodes).
	//
	// Replaces the node-wide NDEATH invalidation, which rewrote every
	// metadata row of the node and could not finish within
	// DB_TIMEOUT_SEC for large nodes. Holding workMu means no DDATA for
	// this node runs between the reset and the upserts.
	names := make([]string, 0, len(msg.Metrics))
	birthAliases := make([]int64, 0, len(msg.Metrics))
	for _, metric := range msg.Metrics {
		if metric != nil && metric.Alias != nil && metric.Name != nil {
			names = append(names, *metric.Name)
			birthAliases = append(birthAliases, int64(*metric.Alias))
		}
	}
	if len(names) > 0 {
		rerr := withDBRetry("ResetStaleAliases", func() error {
			ctx, cancel := dbCtx()
			defer cancel()
			_, err := pool.Exec(ctx, `
UPDATE metadata SET metric_alias = NULL
WHERE group_name = $1 AND node_name = $2 AND device_name = $3
  AND metric_alias = ANY($4::bigint[])
  AND NOT (metric_name = ANY($5::text[]))`,
				SPARKPLUG_GROUP_ID, node_id, device_id, birthAliases, names)
			return err
		})
		if rerr != nil {
			log.Error().Err(rerr).
				Str("node_id", node_id).
				Str("device_id", device_id).
				Msg("ResetStaleAliases")
		}
	}

	for i := 0; i < len(msg.Metrics); i += SQL_BATCH_MAX {
		b := &pgx.Batch{}
		// The WHERE on DO UPDATE skips the write when the alias is
		// unchanged — the common case on every rebirth. v4 rewrote the
		// row unconditionally (part of normalgw.metadata's bloat).
		sqlStatement := `
INSERT INTO metadata (group_name, node_name, device_name, metric_name, metric_alias)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (group_name, node_name, device_name, metric_name)
DO
 UPDATE SET metric_alias = EXCLUDED.metric_alias
 WHERE metadata.metric_alias IS DISTINCT FROM EXCLUDED.metric_alias;`
		alias_mu.Lock()
		for _, metric := range msg.Metrics[i:min(i+SQL_BATCH_MAX, len(msg.Metrics))] {
			if metric == nil || metric.Alias == nil || metric.Name == nil {
				continue
			}
			b.Queue(sqlStatement, SPARKPLUG_GROUP_ID, node_id, device_id, metric.Name, metric.Alias)
			aliases[fmt.Sprintf("%s\x00%s\x00%d", node_id, device_id, *metric.Alias)] = *metric.Name
		}
		alias_mu.Unlock()

		tic := time.Now()
		// Retry with a fresh ctx per attempt: a retried batch must not
		// inherit a nearly-expired deadline from the failed attempt.
		qerr := withDBRetry("UpdateAliases", func() error {
			actx, acancel := dbCtx()
			defer acancel()
			batchResults := pool.SendBatch(actx, b)
			defer batchResults.Close()
			rows, err := batchResults.Query()
			if rows != nil {
				rows.Close()
			}
			if err != nil && !errors.Is(err, pgx.ErrNoRows) && !errors.Is(err, NoResults) {
				return err
			}
			return nil
		})
		if qerr != nil {
			log.Error().Err(qerr).
				Str("node_id", node_id).
				Str("device_id", device_id).
				Msg("UpdateAliases")
		} else {
			log.Debug().
				Dur("dt", time.Since(tic)).
				Str("node_id", node_id).
				Str("device_id", device_id).
				Msg("UpdateAliases batch")
		}
	}
}

// ndeathInvalidate gates the legacy node-wide alias invalidation on
// NDEATH. Off by default since v5: updateAliases now invalidates per
// device on every DBIRTH, which is both sufficient (DDATA for a device
// only follows its DBIRTH) and cheap. Set NDEATH_INVALIDATE=1 to
// restore the v4 behavior.
var ndeathInvalidate = getEnvBool("NDEATH_INVALIDATE", false)

func invalidateAliases(node_id string) {
	if !ndeathInvalidate {
		log.Info().
			Str("node_id", node_id).
			Msg("NDEATH: alias invalidation deferred to per-device DBIRTH reset")
		return
	}
	log.Info().
		Str("node_id", node_id).
		Msg("NDEATH: invalidating aliases")

	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()
	if state == nil {
		return
	}

	// Single-flight: if an invalidation for this node is already
	// running, this pass is redundant — it would null the same row
	// set. v3 launched one unboundedly-retrying goroutine per NDEATH;
	// under a rebirth storm those goroutines ran the same multi-row
	// UPDATE concurrently and self-deadlocked (SQLSTATE 40P01).
	if !state.invMu.TryLock() {
		log.Debug().Str("node_id", node_id).
			Msg("Alias invalidation already in flight; coalescing")
		return
	}
	defer state.invMu.Unlock()

	// Serialize against DBIRTH alias/metadata updates for this node.
	// updateAliases/updateMetadata hold state.workMu; v3 invalidated
	// WITHOUT it, so invalidation interleaved with 50-row upsert
	// batches (one implicit server-side transaction each) and the two
	// acquired row locks in different orders — the deadlock cycle.
	// workMu, not mu: this can run for minutes, and mu is taken by the
	// shared MQTT dispatch goroutine.
	state.workMu.Lock()
	defer state.workMu.Unlock()

	sqlStatement := `
UPDATE metadata
SET metric_alias = NULL
WHERE group_name = $1 AND node_name = $2
  AND metric_alias IS NOT NULL
`
	// Bounded retry with backoff. v3 retried forever at 1s — a
	// persistent failure spun a goroutine (and lock churn) for the
	// life of the process. On give-up the node stays DESYNCED and the
	// next rebirth cycle retries the invalidation.
	maxAttempts := getEnvInt("INVALIDATE_MAX_ATTEMPTS", 5)
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		ctx, cancel := dbCtx()
		_, err := pool.Exec(ctx, sqlStatement,
			SPARKPLUG_GROUP_ID, node_id)
		cancel()
		if err == nil {
			if attempt > 1 {
				log.Info().Str("node_id", node_id).Int("attempts", attempt).
					Msg("Alias invalidation succeeded after retry")
			}
			return
		}
		if attempt >= maxAttempts {
			log.Error().Err(err).
				Str("node_id", node_id).
				Int("attempts", attempt).
				Msg("Error invalidating aliases after bounded retries; giving up (next rebirth retries). " +
					"Stale metric_alias rows can misroute future inserts — investigate this node")
			return
		}
		log.Warn().Err(err).
			Str("node_id", node_id).
			Int("attempt", attempt).
			Dur("backoff", backoff).
			Msg("Error invalidating aliases; retrying")
		time.Sleep(backoff)
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func marshalProperties(props *sparkplug.Payload_PropertySet) ([]byte, error) {
	if props == nil {
		return []byte("{}"), nil
	}
	value_map := make(map[string]*sparkplug.Payload_PropertyValue)
	for i := 0; i < len(props.Keys) && i < len(props.Values); i++ {
		value_map[props.Keys[i]] = props.Values[i]
	}
	return json.Marshal(value_map)
}

func updateMetadata(topic []string, msg *sparkplug.Payload) {
	node_id := topic[3]
	group_id := topic[1]
	device_id := topic[4]

	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()

	state.workMu.Lock()
	defer state.workMu.Unlock()
	log.Info().
		Str("node_id", node_id).
		Str("device_id", device_id).
		Msg("DBIRTH: Updating metadata")

	for i := 0; i < len(msg.Metrics); i += SQL_BATCH_MAX {
		b := &pgx.Batch{}
		updates := 0
		// Skip the write when properties are unchanged — true for almost
		// every metric on every rebirth. v4 rewrote each row each time:
		// 9.3 billion updates and a 175 GB metadata table on DGS
		// (2026-11-10), which made every metadata statement slow.
		// properties is json (not jsonb, so no = operator); compare as
		// text. marshalProperties is deterministic (encoding/json sorts
		// map keys) and json stores input text verbatim, so equal
		// properties compare equal. $5 is passed as text so both uses
		// deduce the same parameter type.
		sqlStatement := `
UPDATE metadata
SET properties = $5::text::json
WHERE group_name = $1 AND node_name = $2 AND device_name = $3 AND metric_alias = $4
  AND properties::text IS DISTINCT FROM $5::text`
		for _, metric := range msg.Metrics[i:min(i+SQL_BATCH_MAX, len(msg.Metrics))] {
			if metric == nil || metric.Properties == nil {
				continue
			}
			props_json, err := marshalProperties(metric.Properties)
			if err != nil {
				log.Warn().Err(err).Msg("Error encoding properties json")
				continue
			}
			updates++
			b.Queue(sqlStatement, group_id, node_id, device_id, metric.Alias, string(props_json))
		}
		if updates == 0 {
			continue
		}
		qerr := withDBRetry("UpdateMetadata", func() error {
			actx, acancel := dbCtx()
			defer acancel()
			batchResults := pool.SendBatch(actx, b)
			defer batchResults.Close()
			rows, err := batchResults.Query()
			if rows != nil {
				rows.Close()
			}
			return err
		})
		if qerr != nil {
			log.Error().Err(qerr).
				Str("node_id", node_id).
				Str("device_id", device_id).
				Msg("UpdateMetadata")
		}
	}
}

func upsertNodeMetadata(topic []string, msg *sparkplug.Payload) {
	node_id := topic[3]
	group_id := topic[1]

	// BeginFunc rolls back on any error and returns the connection to
	// the pool clean. v3 panicked on Begin failure (crashing the
	// process from a message-handler goroutine) and attempted Commit
	// after batch errors.
	err := withDBRetry("upsertNodeMetadata", func() error {
		actx, acancel := dbCtx()
		defer acancel()
		return pool.BeginFunc(actx, func(tx pgx.Tx) error {
			b := &pgx.Batch{}
			queued := 0
			sqlStatement := `
INSERT INTO node_metadata (name, group_name, node_name, metadata)
VALUES ($1, $2, $3, $4)
ON CONFLICT (name, group_name, node_name)
DO
 UPDATE SET metadata = EXCLUDED.metadata;`
			for _, metric := range msg.Metrics {
				if metric.Name == nil || *metric.Name == "" {
					log.Warn().Msg("Skipping node metric with empty name")
					continue
				}
				props_json, err := marshalProperties(metric.Properties)
				if err != nil {
					log.Warn().Err(err).Msg("Error encoding node data properties json")
					continue
				}
				b.Queue(sqlStatement, *metric.Name, group_id, node_id, props_json)
				queued++
			}
			batchResults := tx.SendBatch(actx, b)
			for i := 0; i < queued; i++ {
				if _, err := batchResults.Exec(); err != nil {
					batchResults.Close()
					return err
				}
			}
			return batchResults.Close()
		})
	})
	if err != nil {
		log.Warn().Err(err).Str("node_id", node_id).Msg("Error upserting node metadata")
	}
}

func makeScalar(msg *sparkplug.Payload_Metric) float64 {
	var rv float64 = math.NaN()
	if msg.IsNull != nil && *msg.IsNull {
		return rv
	}
	switch msg.Value.(type) {
	case *sparkplug.Payload_Metric_IntValue:
		rv = float64(msg.GetIntValue())
	case *sparkplug.Payload_Metric_LongValue:
		rv = float64(msg.GetLongValue())
	case *sparkplug.Payload_Metric_DoubleValue:
		rv = msg.GetDoubleValue()
	case *sparkplug.Payload_Metric_FloatValue:
		rv = float64(msg.GetFloatValue())
	case *sparkplug.Payload_Metric_BooleanValue:
		if msg.GetBooleanValue() {
			rv = 1
		} else {
			rv = 0
		}
	default:
		log.Debug().Str("val", fmt.Sprintf("%T", msg.Value)).Msg("UnsupportedDatatype")
		return rv
	}
	return rv
}

func insertData(topic []string, msg *sparkplug.Payload) {
	group_id := topic[1]
	node_id := topic[3]
	device_id := topic[4]

	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()

	// workMu serializes inserts against this node's DBIRTH alias
	// updates and alias invalidation (per-node DDATA is sequential in
	// Sparkplug, so this costs nothing in the steady state). Scalar
	// fields go through the mu-guarded accessors so the shared MQTT
	// dispatch goroutine never waits behind this node's DB work.
	state.workMu.Lock()
	defer state.workMu.Unlock()
	log.Debug().
		Str("node_id", node_id).
		Str("device_id", device_id).
		Int("count", len(msg.Metrics)).
		Uint64("seq", *msg.Seq).
		Msg("DDATA: Inserting Data")

	var unmappable []*sparkplug.Payload_Metric

	// INSERT...SELECT inserts zero rows (instead of violating the not-null
	// constraint) when the metric_alias lookup misses, so one unmappable
	// metric can no longer roll back an entire batch of good data.
	const insertStatement = `
INSERT INTO metrics (metric_id, time, value)
SELECT id, to_timestamp($5), $6
FROM metadata
WHERE group_name = $1 AND node_name = $2 AND device_name = $3 AND metric_alias = $4
ON CONFLICT (metric_id, time) DO NOTHING`

	// queued holds the metrics we actually queue, in queue order, so we can
	// map per-statement Exec results back to metrics.
	queued := make([]*sparkplug.Payload_Metric, 0, len(msg.Metrics))

	// good is snapshotted per attempt: the batch layout (lgsn upsert
	// first) and the result mapping below must agree, even if the
	// recovery watcher flips the state mid-insert now that we no longer
	// hold the field lock for the whole transaction.
	good := false
	err := withDBRetry("insertData", func() error {
		actx, acancel := dbCtx()
		defer acancel()
		// Reset per attempt: a retried batch re-evaluates every metric.
		unmappable = nil
		queued = queued[:0]
		good = state.getState() == STATE_GOOD
		return pool.BeginFunc(actx, func(tx pgx.Tx) error {
			b := &pgx.Batch{}
			inserts := 0

			if good {
				b.Queue(`
INSERT INTO nodes (group_name, node_name, lgsn) VALUES ($1, $2, $3)
ON CONFLICT (group_name, node_name)
DO UPDATE SET lgsn = $3`, group_id, node_id, *msg.Seq)
				inserts++
			}

			for _, metric := range msg.Metrics {
				if metric.Timestamp == nil || metric.Alias == nil {
					continue
				}
				log.Debug().
					Str("group", SPARKPLUG_GROUP_ID).
					Str("node_id", node_id).
					Str("device_id", device_id).
					Uint64("alias", *metric.Alias).
					Uint64("timestamp", *metric.Timestamp).
					Float64("scalar", makeScalar(metric)).
					Bool("is_historical", metric.IsHistorical != nil && *metric.IsHistorical).
					Msg("Insert")

				if metric.IsHistorical != nil && *metric.IsHistorical {
					state.setHdataReceived(true)
				} else {
					b.Queue(insertStatement, SPARKPLUG_GROUP_ID,
						node_id, device_id,
						*metric.Alias,
						*metric.Timestamp/1000,
						makeScalar(metric),
					)
					inserts++
					queued = append(queued, metric)
				}
			}

			batchResults := tx.SendBatch(actx, b)
			for i := 0; i < inserts; i++ {
				tag, err := batchResults.Exec()
				if err != nil {
					batchResults.Close()
					return err
				}
				// First queued statement (when GOOD) is the lgsn upsert;
				// skip it when mapping results back to metrics.
				if good && i == 0 {
					continue
				}
				metricIdx := i
				if good {
					metricIdx--
				}
				// RowsAffected()==0 means the alias lookup missed (no
				// metadata row) or the row already existed (conflict).
				// Spool it so a later replay can recover it once the
				// device re-births; conflicts replay harmlessly.
				if tag.RowsAffected() == 0 && metricIdx < len(queued) {
					unmappable = append(unmappable, queued[metricIdx])
				}
			}

			err := batchResults.Close()
			if err != nil {
				log.Warn().Err(err).Msg("Commit error")
				return err
			}
			return nil
		})
	})
	if err != nil {
		log.Warn().Err(err).Msg("Skipping insert due to transaction error: adding to recovery log")
		state.setState(STATE_RECOVERING)
		logAllMetrics(node_id, device_id, msg.Metrics, false)
	} else {
		if good && msg.Seq != nil {
			state.setLgsn(*msg.Seq)
		}
		if len(unmappable) > 0 {
			log.Info().
				Str("node_id", node_id).
				Str("device_id", device_id).
				Int("unmappable", len(unmappable)).
				Int("inserted", len(queued)-len(unmappable)).
				Msg("DDATA: partial insert, spooling unmappable metrics to recovery log")
			logAllMetrics(node_id, device_id, unmappable, false)
		}
		logAllMetrics(node_id, device_id, msg.Metrics, true)
	}
}

func getBDSeq(payload *sparkplug.Payload) int {
	bdSeq := 0
	for _, metric := range payload.Metrics {
		if metric == nil || metric.Name == nil {
			continue
		}
		if *metric.Name == BD_SEQUENCE {
			bdSeq = int(makeScalar(metric))
		}
	}
	return bdSeq
}

func createNodeConnection(topic []string, payload *sparkplug.Payload) {
	node_id := topic[3]
	group_id := topic[1]

	bdSeq := getBDSeq(payload)

	if bdSeq == 0 {
		log.Warn().Msg("createNodeConnection: BD_SEQUENCE not found in NBIRTH message")
		return
	}
	if payload.Timestamp == nil {
		log.Warn().Str("node_id", node_id).Msg("createNodeConnection: NBIRTH missing timestamp")
		return
	}

	log.Info().
		Str("node_id", node_id).
		Str("group_id", group_id).
		Int("bdSeq", bdSeq).
		Msg("node connected")

	// BeginFunc: any error — including a failed Begin — rolls back and
	// returns the connection clean. v3 used Begin + early returns
	// WITHOUT Rollback: each failure leaked a pooled conn whose
	// session sat idle-in-transaction(aborted) holding row locks
	// forever. Those zombies were the standing deadlock partners in
	// every rebirth storm (41 observed in one incident).
	err := withDBRetry("createNodeConnection", func() error {
		actx, acancel := dbCtx()
		defer acancel()
		return pool.BeginFunc(actx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(actx, `
INSERT INTO nodes (group_name, node_name, last_nbirth)
VALUES ($1, $2, to_timestamp($3))
ON CONFLICT (group_name, node_name)
DO UPDATE SET last_nbirth = to_timestamp($3)
`, group_id, node_id, *payload.Timestamp/1000); err != nil {
				return fmt.Errorf("insert node: %w", err)
			}
			if _, err := tx.Exec(actx, `
INSERT INTO node_connections (group_name, node_name, nbirth, bdSeq)
VALUES ($1, $2, to_timestamp($3), $4)
`, group_id, node_id, *payload.Timestamp/1000, bdSeq); err != nil {
				return fmt.Errorf("insert node connection: %w", err)
			}
			return nil
		})
	})
	if err != nil {
		log.Warn().Err(err).Str("node_id", node_id).Msg("createNodeConnection")
	}
}

func closeNodeConnection(topic []string, payload *sparkplug.Payload) {
	node_id := topic[3]
	group_id := topic[1]

	bdSeq := getBDSeq(payload)

	if bdSeq == 0 {
		log.Warn().Msg("closeNodeConnection: BD_SEQUENCE not found in NBIRTH message")
		return
	}
	if payload.Timestamp == nil {
		log.Warn().Str("node_id", node_id).Msg("closeNodeConnection: NDEATH missing timestamp")
		return
	}

	log.Info().
		Str("node_id", node_id).
		Str("group_id", group_id).
		Int("bdSeq", bdSeq).
		Msg("node disconnected")

	// BeginFunc — see createNodeConnection. v3's early returns here
	// leaked aborted-txn pool connections (the zombie class).
	err := withDBRetry("closeNodeConnection", func() error {
		actx, acancel := dbCtx()
		defer acancel()
		return pool.BeginFunc(actx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(actx, `
INSERT INTO nodes (group_name, node_name, last_ndeath)
VALUES ($1, $2, to_timestamp($3))
ON CONFLICT (group_name, node_name)
DO UPDATE SET last_ndeath = to_timestamp($3)
`, group_id, node_id, *payload.Timestamp/1000); err != nil {
			return fmt.Errorf("insert node: %w", err)
			}
			if _, err := tx.Exec(actx, `
UPDATE node_connections
SET ndeath = to_timestamp($4)
WHERE group_name = $1 AND node_name = $2 AND bdSeq = $3
`, group_id, node_id, bdSeq, *payload.Timestamp/1000); err != nil {
				return fmt.Errorf("update node connection: %w", err)
			}
			return nil
		})
	})
	if err != nil {
		log.Warn().Err(err).Str("node_id", node_id).Msg("closeNodeConnection")
	}
}

// safeID reports whether a topic-derived id is safe for filesystem
// paths and log fields. Topic segments can't contain '/', so the real
// danger is ".." traversal (filepath.Clean after concatenation does
// NOT protect against it) and control characters. INTL-33 S1.
func safeID(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return !strings.ContainsAny(s, "/\\\x00") && !strings.Contains(s, "..")
}

var messagePubHandler mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {
	var topic = strings.Split(msg.Topic(), "/")
	log.Debug().Strs("topic", topic).Msg("Received message")
	if topic[0] != NAMESPACE || topic[1] != SPARKPLUG_GROUP_ID || len(topic) < 4 {
		log.Warn().
			Str("topic", msg.Topic()).
			Msg("Unexpected message received from broker")
		return
	}

	message_type := topic[2]
	node_id := topic[3]

	// Topic-derived ids flow into SQL params, log fields, and the WAL
	// filesystem path. Drop anything path-unsafe before it reaches any
	// of them. Also validates the device segment on DBIRTH/DDATA — v3
	// indexed topic[4] unchecked inside insertData (panic on a
	// 4-segment DDATA topic = process death).
	if !safeID(node_id) {
		log.Warn().Str("topic", msg.Topic()).Msg("Dropping message: unsafe node_id")
		return
	}
	if mt := strings.ToUpper(message_type); mt == "DBIRTH" || mt == "DDATA" {
		if len(topic) != 5 || !safeID(topic[4]) {
			log.Warn().Str("topic", msg.Topic()).Msg("Dropping message: malformed or unsafe device segment")
			return
		}
	}

	payload, err := unmarshalSparkplug(msg.Payload(), PAYLOAD_FORMAT)
	if err != nil {
		log.Warn().
			Str("topic", msg.Topic()).
			Err(err).
			Msg("Could not parse message")
		return
	}

	nodes_mu.Lock()

	if nodes[node_id] == nil {
		log.Info().Str("node_id", node_id).Msg("Starting recovery watcher")
		// INITIAL_NODE_STATE at creation: node_state{} zero value is
		// STATE_GOOD (iota 0), and there is a window before
		// trackVersions sets DESYNCED (after its loadVersion DB
		// round-trip) where insertData would treat the fresh node as
		// GOOD and poison nodes.lgsn from a mid-stream seq. INTL-33 Q15.
		nodes[node_id] = &node_state{state: INITIAL_NODE_STATE}
		go trackVersions(topic[1], node_id)
	}
	state := nodes[node_id]
	nodes_mu.Unlock()

	switch strings.ToUpper(message_type) {
	case "DBIRTH":
		if len(topic) != 5 {
			log.Warn().
				Str("topic", msg.Topic()).
				Msg("DBIRTH received with invalid topic name")
			return
		}
		go func() {
			updateAliases(topic, payload)
			updateMetadata(topic, payload)
		}()
	case "DDATA":
		go insertData(topic, payload)
	case "NDATA":
		if state != nil &&
			payload.Uuid != nil &&
			state.getRecoveryID() == *payload.Uuid {
			log.Info().
				Str("node_id", node_id).
				Msg("Marking recovery complete")
			state.setState(STATE_GOOD)
			state.setRecoveryID("")
		}

		if len(payload.Metrics) > 0 {
			upsertNodeMetadata(topic, payload)
		}

	case "NBIRTH":
		createNodeConnection(topic, payload)
	case "NDEATH":
		go invalidateAliases(node_id)
		state.setState(STATE_DESYNCED)
		closeNodeConnection(topic, payload)
	}
}

var connectHandler mqtt.OnConnectHandler = func(client mqtt.Client) {
	log.Info().Msg("MQTT Connected")
	subTopic := NAMESPACE + "/" + SPARKPLUG_GROUP_ID + "/#"
	if token := client.Subscribe(subTopic, 0, nil); token.Wait() && token.Error() != nil {
		log.Fatal().Err(token.Error()).Msg("Failed to subscribe")
	}
}

var connectLostHandler mqtt.ConnectionLostHandler = func(client mqtt.Client, err error) {
	log.Warn().Err(err).Msg("MQTT Connection lost: marking all nodes as recovering")
	nodes_mu.Lock()
	defer nodes_mu.Unlock()
	for _, v := range nodes {
		v.setState(STATE_DESYNCED)
		v.setHdataReceived(false)
	}
}

func testDatabase() bool {
	ctx, cancel := dbCtx()
	defer cancel()
	err := pool.BeginFunc(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "select 1")
		return err
	})
	return err == nil
}

func loadVersion(group_id string, node_id string) uint64 {
	ctx, cancel := dbCtx()
	defer cancel()
	var lgsn uint64
	err := pool.QueryRow(ctx,
		"SELECT lgsn FROM nodes WHERE group_name = $1 AND node_name = $2",
		group_id, node_id).Scan(&lgsn)
	if err != nil {
		log.Warn().Err(err).Str("node_id", node_id).Msg("Error loading LSGN from database")
		return 0
	} else {
		return lgsn
	}
}

func makeRetryCmd(node_id string) string {
	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()

	state.mu.Lock()
	if state.recovery_id == "" {
		state.recovery_id = uuid.New().String()
	}
	recoveryID := state.recovery_id
	lgsn := state.lgsn
	state.mu.Unlock()

	lpos := "Log Position"
	msg := sparkplug.Payload{
		Uuid: &recoveryID,
		Metrics: []*sparkplug.Payload_Metric{
			{
				Name: &lpos,
				Value: &sparkplug.Payload_Metric_LongValue{
					LongValue: lgsn,
				},
			},
		},
	}
	bin, _ := proto.Marshal(&msg)
	return compress(bin)
}

// trackVersions manages per-node recovery state. A node is either GOOD (both
// MQTT and Postgres sessions working, LGSN advancing normally), RECOVERING
// (waiting for historical backfill after a gap), or DESYNCED (re-requesting
// data from the node).
func trackVersions(group_id string, node_id string) {
	var TRACK_VERSION_EPOCH = 300 * time.Second
	// After this many consecutive DESYNCED→RECOVERING cycles with no hdata
	// received, give up and mark the node GOOD. Prevents an unbounded
	// retry-request loop that wipes alias maps and generates .recovery files
	// when a node cannot fulfill the requested sequence number.
	maxRecoveryAttempts := getEnvInt("MAX_RECOVERY_ATTEMPTS", 5)
	// After this many consecutive RECOVERING checks with no hdata received,
	// give up waiting for backfill and mark the node GOOD (accepting the
	// gap). This is the escape hatch for a node live-locked in RECOVERING:
	// transient insert failures can keep re-poking state=RECOVERING before
	// the DESYNCED branch (and its give-up path) ever runs. 6 checks ≈ 30m.
	recoveringGiveupChecks := getEnvInt("RECOVERING_GIVEUP_CHECKS", 6)

	nodes_mu.Lock()
	state := nodes[node_id]
	nodes_mu.Unlock()

	state.setLgsn(loadVersion(group_id, node_id))
	state.setState(INITIAL_NODE_STATE)
	log.Info().
		Str("node_id", node_id).
		Uint64("lgsn", state.getLgsn()).
		Msg("Loaded LGSN from database")

	recoveryAttempts := 0
	recoveringNoHdata := 0
	for {
		log.Info().
			Str("node_id", node_id).
			Int("state", state.getState()).
			Int("recovery_attempts", recoveryAttempts).
			Bool("hdata", state.hdataReceived()).
			Msg("Checking recovery state")

		for !testDatabase() {
			log.Debug().Str("node_id", node_id).Msg("Waiting for database")
			time.Sleep(2 * time.Second)
		}

		switch state.getState() {
		case STATE_DESYNCED:
			if maxRecoveryAttempts > 0 && recoveryAttempts >= maxRecoveryAttempts {
				log.Warn().
					Str("node_id", node_id).
					Int("attempts", recoveryAttempts).
					Msg("Max recovery attempts reached; giving up on historical backfill")
				state.setState(STATE_GOOD)
				state.setRecoveryID("")
				recoveryAttempts = 0
				break
			}
			log.Info().
				Uint64("seq", state.getLgsn()).
				Str("node_id", node_id).
				Msg("Sending retry request")
			token := client.Publish(NAMESPACE+"/"+SPARKPLUG_GROUP_ID+"/NCMD"+"/"+node_id,
				1, false, makeRetryCmd(node_id))
			if token.Wait() && token.Error() == nil {
				state.setState(STATE_RECOVERING)
				recoveryAttempts++
			}
		case STATE_RECOVERING:
			if !state.hdataReceived() {
				recoveringNoHdata++
				if recoveringGiveupChecks > 0 && recoveringNoHdata >= recoveringGiveupChecks {
					log.Warn().
						Str("node_id", node_id).
						Int("checks", recoveringNoHdata).
						Msg("No historical data after repeated recovery checks; marking node GOOD (accepting gap)")
					state.setState(STATE_GOOD)
					state.setRecoveryID("")
					recoveryAttempts = 0
					recoveringNoHdata = 0
				} else {
					state.setState(STATE_DESYNCED)
				}
			} else {
				recoveringNoHdata = 0
			}
		case STATE_GOOD:
			// Only reset on full recovery (NDATA UUID match → STATE_GOOD).
			// Partial hdata in RECOVERING does not reset the counter — a node
			// that keeps bouncing DESYNCED→RECOVERING with only heartbeat
			// traffic would otherwise never exhaust the limit.
			recoveryAttempts = 0
			recoveringNoHdata = 0
		}
		state.setHdataReceived(false)
		time.Sleep(TRACK_VERSION_EPOCH)
	}
}

func connect() mqtt.Client {
	opts := mqtt.NewClientOptions()
	opts.KeepAlive = 300
	opts.PingTimeout = 60 * time.Second

	broker := fmt.Sprintf("tcp://%s:%d", MQTT_BROKER, MQTT_PORT)
	if mqttCertFile != "" || mqttKeyFile != "" || mqttCAFile != "" {
		log.Info().Msg("Configuring TLS")
		broker = fmt.Sprintf("tls://%s:%d", MQTT_BROKER, MQTT_PORT)
		opts.SetTLSConfig(makeMQTTTLSConfig())
	}

	opts.AddBroker(broker)
	opts.SetDefaultPublishHandler(messagePubHandler)
	opts.AutoReconnect = true
	opts.OnConnect = connectHandler
	opts.OnConnectionLost = connectLostHandler
	opts.SetClientID(MQTT_CLIENT_ID)
	if MQTT_USERNAME != "" && MQTT_PASSWORD != "" {
		opts.SetUsername(MQTT_USERNAME)
		opts.SetPassword(MQTT_PASSWORD)
	}

	client := mqtt.NewClient(opts)

	for token := client.Connect(); token.Wait() && token.Error() != nil; {
		log.Error().
			Err(token.Error()).
			Msg("Mqtt connection failed, retrying in 2 seconds")
		time.Sleep(2 * time.Second)
	}

	return client
}

func setupLog() {
	zerolog.TimeFieldFormat = time.RFC3339Nano
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	if debug {
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
	}
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339Nano})
}

func main() {
	setupLog()

	nodes = make(map[string]*node_state)
	aliases = make(map[string]string)
	ctx, cancel := dbCtx()
	defer cancel()
	var err error
	pool, err = pgxpool.ConnectConfig(ctx, makeDbConfig())
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	client = connect()
	go recoveryWorker()

	exit := make(chan string)
	<-exit
}
