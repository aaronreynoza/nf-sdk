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
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v4"
	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
	"github.com/rs/zerolog/log"
)

var DATA_DIR = getEnv("DATA_DIR", "data")

var RECOVERY_STRIDE = getEnvInt("RECOVERY_STRIDE", 1000)

// Spool bounds (v4). v3 had none: sick nodes spooled without limit
// until the disk filled and the connector died FTL — the DGS ENOSPC
// outage (51 GB / 9 days from one node).
var (
	// Per-node byte cap across all segment files; overflow is
	// dead-lettered (.tooold), oldest first.
	SPOOL_MAX_BYTES_PER_NODE = int64(getEnvInt("SPOOL_MAX_MB_PER_NODE", 256)) << 20
	// Segments that could not resolve within this age are dead-lettered
	// — a segment this stale will never resolve (the node's metadata
	// has moved on). v3 retried unresolvable segments FOREVER, which is
	// how one sick node churned the backlog without bound.
	SPOOL_MAX_AGE = time.Duration(getEnvInt("SPOOL_MAX_AGE_HOURS", 72)) * time.Hour
	// Dead letters are deleted after this age so the .tooold pile
	// itself cannot fill the disk (13.8k files on DGS).
	SPOOL_TOOOLD_KEEP = time.Duration(getEnvInt("SPOOL_TOOOLD_KEEP_HOURS", 168)) * time.Hour
	// Stop spooling when the filesystem holding DATA_DIR drops below
	// this free percentage. v3 spooled straight into a full disk and
	// then died FTL on ENOSPC (the DGS outage).
	SPOOL_DISK_MIN_FREE_PCT = getEnvInt("SPOOL_DISK_MIN_FREE_PCT", 15)
)

// diskFreePct returns the free percentage of the filesystem holding dir.
func diskFreePct(dir string) (float64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return -1, err
	}
	if st.Blocks == 0 {
		return -1, errors.New("statfs: zero blocks")
	}
	return float64(st.Bavail) / float64(st.Blocks) * 100, nil
}

var spoolWarnMu sync.Mutex
var lastSpoolWarn time.Time

// warnSpoolThrottled rate-limits spool-drop warnings: during a storm
// logAllMetrics is called per failed batch, which would itself flood
// the journal.
func warnSpoolThrottled(reason string) {
	spoolWarnMu.Lock()
	defer spoolWarnMu.Unlock()
	if time.Since(lastSpoolWarn) > time.Minute {
		lastSpoolWarn = time.Now()
		log.Error().Str("reason", reason).
			Msg("Spool write skipped — live ingest continues; investigate disk pressure")
	}
}

type record struct {
	Name [36]byte
	Ts   uint64
	Val  float64
}

// aliasRecordPrefix marks a WAL record whose metric name could not be
// resolved when it was spooled (alias map wiped / device not yet birthed).
// The number after the prefix is the Sparkplug metric alias.
const aliasRecordPrefix = "!alias:"

// errUnresolved is returned by insertRecoveryData when some records could
// not be matched to metadata rows yet. It is transient: the segment is
// kept and retried (with backoff) so data lands once the device re-births.
var errUnresolved = errors.New("some records unresolved against metadata")

// recordName decodes a WAL record name, stripping trailing NUL padding.
func recordName(r record) string {
	return strings.TrimRight(string(r.Name[:]), "\x00")
}

// recoveryBackoff tracks per-segment retry state for transient replay
// failures (DB timeouts, unresolved metadata). Files are skipped until
// their backoff expires instead of being retried every walk.
type retryState struct {
	failures  int
	nextRetry time.Time
}

var recoveryBackoff = map[string]*retryState{}

func backoffFor(failures int) time.Duration {
	d := 30 * time.Second
	for i := 1; i < failures; i++ {
		d *= 2
		if d >= time.Hour {
			return time.Hour
		}
	}
	return d
}

func logAllMetrics(node_id string, device_id string,
	metrics []*sparkplug.Payload_Metric, only_historical bool) {
	// Disk watermark guard: below the free-space floor, drop spool
	// writes instead of helping fill the disk. The cap enforcer keeps
	// shedding and the replay worker keeps draining, so the spool can
	// resume once space frees up.
	if freePct, err := diskFreePct(DATA_DIR); err == nil && freePct < float64(SPOOL_DISK_MIN_FREE_PCT) {
		warnSpoolThrottled(fmt.Sprintf("disk free %.1f%% below %d%% minimum",
			freePct, SPOOL_DISK_MIN_FREE_PCT))
		return
	}

	now := time.Now()

	time_bucket := fmt.Sprintf("%02d-%02d-%02dT%02d:00",
		now.Year(), now.Month(), now.Day(), now.Hour())
	os.MkdirAll(DATA_DIR+"/"+SPARKPLUG_GROUP_ID+"/"+
		node_id+"/"+
		device_id, 0750)
	f, err := os.OpenFile(filepath.Clean(DATA_DIR+"/"+SPARKPLUG_GROUP_ID+"/"+
		node_id+"/"+device_id+"/"+time_bucket),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		// v3: log.Fatal here — one ENOSPC killed the process, systemd
		// crash-looped 7x in <1s and gave up for 2.3 days (DGS). Now:
		// lose the spool batch, keep ingesting live data. A historian
		// that stops ingesting LIVE data because it cannot spool is the
		// worst of both worlds.
		warnSpoolThrottled(fmt.Sprintf("cannot open segment: %v", err))
		return
	}
	defer func() {
		f.Close()
	}()

	alias_mu.Lock()
	defer alias_mu.Unlock()
	for _, m := range metrics {
		var name string
		if m.Name != nil {
			name = *m.Name
		} else if m.Alias != nil {
			name = aliases[fmt.Sprintf("%s\x00%s\x00%d", node_id, device_id, *m.Alias)]
		} else {
			continue
		}
		if name == "" {
			// Name unresolvable (alias map wiped / device not yet
			// birthed). Spool an alias-encoded record instead of
			// dropping the data point: replay resolves the alias via
			// metadata.metric_alias once the device re-births.
			if m.Alias == nil {
				log.Debug().Msg("Can't log historical metric: no name and no alias")
				continue
			}
			name = fmt.Sprintf("%s%d", aliasRecordPrefix, *m.Alias)
		}

		if only_historical && (m.IsHistorical == nil || !*m.IsHistorical) {
			continue
		}

		if m.Timestamp == nil {
			continue
		}

		// copy truncates at 36 bytes naturally; never slice the
		// string (name[:36] panics on names shorter than 36 bytes).
		var data record
		copy(data.Name[:], name)
		data.Ts = *m.Timestamp
		data.Val = makeScalar(m)

		err = binary.Write(f, binary.LittleEndian, data)
		if err != nil {
			// v3: log.Fatal — see above. Drop the rest of this batch,
			// stay alive.
			warnSpoolThrottled(fmt.Sprintf("segment write failed: %v", err))
			return
		}
	}
}

// segmentBucket parses a segment filename (with or without .recovery
// suffix) into its hour bucket start. ok=false on malformed names —
// callers must NOT dead-letter files they cannot parse (Q4: v4's first
// cut aged malformed names to year-0 and silently .tooold'd them).
func segmentBucket(name string) (time.Time, bool) {
	name = strings.TrimSuffix(name, ".recovery")
	var year, month, day, hour int
	if n, _ := fmt.Sscanf(name, "%d-%02d-%02dT%02d:00", &year, &month, &day, &hour); n != 4 {
		return time.Time{}, false
	}
	return time.Date(year, time.Month(month), day, hour, 0, 0, 0, time.Local), true
}

func recoverFile(path string, info os.FileInfo, err error) error {
	if info == nil {
		log.Warn().Str("path", path).Err(err).Msg("Error during walk")
		return nil
	}
	if info.Mode()&fs.ModeDir > 0 {
		return nil
	}
	if info.Size() == 0 {
		os.Remove(path)
		return nil
	}
	dir, chunk := filepath.Split(path)
	dir, device_id := filepath.Split(filepath.Clean(dir))
	_, node_id := filepath.Split(filepath.Clean(dir))
	now := time.Now()
	if strings.HasSuffix(path, ".tooold") {
		return nil
	}
	bucketStart, ok := segmentBucket(chunk)
	if !ok {
		// Unknown file in the spool tree — leave it alone (Q4).
		log.Warn().Str("path", path).Msg("Unparseable segment name; skipping")
		return nil
	}
	// Never replay the live bucket. logAllMetrics appends to the
	// current hour's segment; v3's guard for this was compiled out
	// (if false && ...), so the worker renamed and replayed segments
	// mid-append — and os.Remove on success silently discarded records
	// appended between read and remove. A segment becomes a replay
	// candidate only once its hour has ended.
	currentBucket := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, time.Local)
	if !bucketStart.Before(currentBucket) {
		return nil
	}
	// Age-out: dead-letter segments too old to ever resolve instead of
	// retrying them forever (see SPOOL_MAX_AGE).
	if now.Sub(bucketStart) > SPOOL_MAX_AGE {
		log.Warn().Str("path", path).Dur("age", now.Sub(bucketStart)).
			Msg("Segment exceeded max spool age; marking tooold")
		delete(recoveryBackoff, path)
		os.Rename(path, path+".tooold")
		return nil
	}
	// Transient-failure backoff: skip segments that aren't due for
	// retry yet (DB timeouts, unresolved metadata) instead of
	// hammering them on every 5-second walk.
	if rs, ok := recoveryBackoff[path]; ok && now.Before(rs.nextRetry) {
		return nil
	}
	log.Info().
		Str("path", path).
		Str("chunk", chunk).
		Msg("Recovering segment")

	if !strings.HasSuffix(path, ".recovery") {
		err := os.Rename(path, path+".recovery")
		if err != nil {
			log.Warn().Err(err).
				Str("path", path).
				Msg("Could not rename segment")
			return nil
		}
		path = path + ".recovery"
	}

	var tmp record
	var data = make([]record, info.Size()/int64(binary.Size(tmp)))
	f, err := os.OpenFile(filepath.Clean(path), os.O_RDONLY, 0600)
	if err != nil {
		log.Warn().
			Str("path", path).
			Err(err).Msg("Cannot open historical data")
		return nil
	}
	defer func() {
		f.Close()
	}()
	err = binary.Read(f, binary.LittleEndian, data)
	if err != nil {
		log.Warn().
			Str("path", path).
			Err(err).Msg("Cannot read historical data")
		return nil
	}

	err = insertRecoveryData(node_id, device_id, data)
	if err == nil {
		delete(recoveryBackoff, path)
		os.Remove(path)
	} else {
		log.Error().Err(err).
			Str("path", path).
			Msg("Recovery failed")

		errStr := err.Error()
		// Only "not permitted on chunk" (data outside TimescaleDB's
		// retention window) is unambiguously permanent — mark .tooold
		// so the worker stops retrying. Lookup misses are transient
		// (metadata appears when the device re-births) and DB errors
		// may clear, so everything else retries with capped backoff.
		if strings.Contains(errStr, "not permitted on chunk") {
			log.Warn().Str("path", path).Msg("Marking unrecoverable segment as tooold")
			delete(recoveryBackoff, path)
			os.Rename(path, path+".tooold")
		} else {
			rs := recoveryBackoff[path]
			if rs == nil {
				rs = &retryState{}
				recoveryBackoff[path] = rs
			}
			rs.failures++
			rs.nextRetry = time.Now().Add(backoffFor(rs.failures))
			log.Warn().
				Str("path", path).
				Int("failures", rs.failures).
				Time("next_retry", rs.nextRetry).
				Msg("Recovery retry scheduled with backoff")
		}
	}

	return nil
}

func insertRecoveryData(node_id string, device_id string, data []record) error {
	log.Debug().
		Str("node_id", node_id).
		Str("device_id", device_id).
		Msg("Inserting values")

	// Lookup-first replay (v4). v3 used INSERT...SELECT per record and
	// counted every 0-rows result as unresolved — but 0 rows ALSO
	// means ON CONFLICT duplicate, so a segment containing even one
	// already-landed record was "unresolved" forever and churned the
	// retry loop without bound. Here only a true metadata lookup miss
	// counts as unresolved (transient — retried with backoff so data
	// lands once the device re-births); duplicates are no-ops.
	const lookupByName = `
SELECT id FROM metadata
WHERE group_name = $1 AND node_name = $2 AND device_name = $3 AND metric_name = $4`
	const lookupByAlias = `
SELECT id FROM metadata
WHERE group_name = $1 AND node_name = $2 AND device_name = $3 AND metric_alias = $4`
	const insertResolved = `
INSERT INTO metrics (metric_id, time, value)
VALUES ($1, to_timestamp($2), $3)
ON CONFLICT (metric_id, time) DO NOTHING`
	// Replay in RECOVERY_STRIDE-sized chunks: segments can hold millions
	// of records (240MB+ observed in production), and a single
	// transaction would never fit inside dbCtx's deadline.
	misses := 0
	for start := 0; start < len(data); start += RECOVERY_STRIDE {
		end := start + RECOVERY_STRIDE
		if end > len(data) {
			end = len(data)
		}
		chunkMisses, err := insertRecoveryChunk(node_id, device_id, data[start:end], lookupByName, lookupByAlias, insertResolved)
		if err != nil {
			return err
		}
		misses += chunkMisses
	}
	log.Info().
		Str("node_id", node_id).
		Str("device_id", device_id).
		Int("count", len(data)).
		Int("unresolved", misses).
		Msg("Recovery complete")
	if misses > 0 {
		return errUnresolved
	}
	return nil
}

func insertRecoveryChunk(node_id, device_id string, data []record, lookupByName, lookupByAlias, insertResolved string) (int, error) {
	misses := 0
	err := withDBRetry("insertRecoveryChunk", func() error {
		actx, acancel := dbCtx()
		defer acancel()
		// Reset per attempt: a retried chunk re-resolves every record.
		misses = 0
		return pool.BeginFunc(actx, func(tx pgx.Tx) error {
			// Phase 1: resolve metric IDs in one pipelined round trip.
			// ErrNoRows is a true transient miss (metadata appears when
			// the device re-births). Malformed alias records can never
			// resolve — log and drop rather than retry forever.
			ids := make([]int, len(data))
			valids := make([]int, 0, len(data))
			lb := &pgx.Batch{}
			for idx, val := range data {
				name := recordName(val)
				if aliasStr, ok := strings.CutPrefix(name, aliasRecordPrefix); ok {
					alias, perr := strconv.ParseUint(aliasStr, 10, 64)
					if perr != nil {
						log.Warn().Str("record", name).Msg("Dropping malformed alias WAL record")
						continue
					}
					lb.Queue(lookupByAlias, SPARKPLUG_GROUP_ID, node_id, device_id, alias)
				} else {
					lb.Queue(lookupByName, SPARKPLUG_GROUP_ID, node_id, device_id, name)
				}
				valids = append(valids, idx)
			}
			if len(valids) == 0 {
				return nil
			}

			lbr := tx.SendBatch(actx, lb)
			resolved := make([]int, 0, len(valids))
			for _, idx := range valids {
				var id int
				err := lbr.QueryRow().Scan(&id)
				if err == pgx.ErrNoRows {
					misses++
					continue
				}
				if err != nil {
					lbr.Close()
					return err
				}
				// Note: metric_alias is not unique per device (stale rows
				// can share an alias until invalidation nulls them); a
				// multi-match resolves to an arbitrary row. Same ambiguity
				// as v3's INSERT...SELECT, which inserted one row PER match.
				ids[idx] = id
				resolved = append(resolved, idx)
			}
			if err := lbr.Close(); err != nil {
				return err
			}

			// Phase 2: insert resolved rows in one batch. ON CONFLICT
			// duplicates are no-ops — NOT counted as misses.
			ib := &pgx.Batch{}
			for _, idx := range resolved {
				ib.Queue(insertResolved, ids[idx], data[idx].Ts/1000, data[idx].Val)
			}
			ibr := tx.SendBatch(actx, ib)
			for range resolved {
				if _, err := ibr.Exec(); err != nil {
					ibr.Close()
					return err
				}
			}
			if err := ibr.Close(); err != nil {
				log.Warn().Err(err).Msg("Recovery commit error")
				return err
			}
			return nil
		})
	})
	return misses, err
}

func recoveryWorker() {
	for {
		filepath.Walk(DATA_DIR, recoverFile)
		enforceSpoolCaps()
		if freePct, err := diskFreePct(DATA_DIR); err == nil && freePct < float64(SPOOL_DISK_MIN_FREE_PCT) {
			warnSpoolThrottled(fmt.Sprintf("disk free %.1f%% below %d%% minimum",
				freePct, SPOOL_DISK_MIN_FREE_PCT))
		}
		time.Sleep(5 * time.Second)
	}
}

// enforceSpoolCaps bounds the on-disk spool; v3 had no bound at all.
// Per node: segments over SPOOL_MAX_BYTES_PER_NODE are dead-lettered
// (.tooold, oldest first); .tooold dead letters older than
// SPOOL_TOOOLD_KEEP are deleted so the dead-letter pile cannot itself
// fill the disk.
func enforceSpoolCaps() {
	type seg struct {
		path    string
		modTime time.Time
		size    int64
	}
	byNode := map[string][]seg{}
	var deadLetters []seg
	root := filepath.Join(DATA_DIR, SPARKPLUG_GROUP_ID)
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return nil
		}
		// DATA_DIR/<group>/<node>/<device>/<segment>
		parts := strings.Split(rel, string(os.PathSeparator))
		if len(parts) < 2 {
			return nil
		}
		s := seg{path, info.ModTime(), info.Size()}
		if strings.HasSuffix(path, ".tooold") {
			deadLetters = append(deadLetters, s)
		} else {
			byNode[parts[0]] = append(byNode[parts[0]], s)
		}
		return nil
	})

	now := time.Now()
	for _, s := range deadLetters {
		if now.Sub(s.modTime) > SPOOL_TOOOLD_KEEP {
			log.Warn().Str("path", s.path).Msg("Deleting aged dead-letter segment")
			os.Remove(s.path)
		}
	}

	for node_id, segs := range byNode {
		var total int64
		for _, s := range segs {
			total += s.size
		}
		if total <= SPOOL_MAX_BYTES_PER_NODE {
			continue
		}
		// Oldest first. Dead-lettering sheds replay debt while keeping
		// the file on disk for forensics until SPOOL_TOOOLD_KEEP.
		sort.Slice(segs, func(i, j int) bool { return segs[i].modTime.Before(segs[j].modTime) })
		currentBucket := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, time.Local)
		for _, s := range segs {
			if total <= SPOOL_MAX_BYTES_PER_NODE {
				break
			}
			// Never dead-letter the live bucket (logAllMetrics is
			// appending to it; a renamed live segment is never replayed
			// and its in-flight appends are lost — review I1) or files
			// whose names we can't parse (Q4).
			bucket, ok := segmentBucket(filepath.Base(s.path))
			if !ok || !bucket.Before(currentBucket) {
				continue
			}
			log.Warn().
				Str("node_id", node_id).
				Str("path", s.path).
				Int64("node_spool_bytes", total).
				Msg("Node spool over cap; dead-lettering oldest segment")
			delete(recoveryBackoff, s.path)
			if rerr := os.Rename(s.path, s.path+".tooold"); rerr == nil {
				total -= s.size
			}
		}
	}
}
