package scylladb

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type tableEstimate struct {
	Partitions int64
	Bytes      int64
}

type estimateTotals struct {
	Partitions int64
	Bytes      int64
	Tables     map[string]tableEstimate
}

// keyspaceEstimateTotals aggregates system.size_estimates, ScyllaDB's per-range
// partition-count and mean-size sampling, into per-table and per-keyspace totals.
func keyspaceEstimateTotals(ctx context.Context, s *Session, keyspace string) estimateTotals {
	totals := estimateTotals{Tables: map[string]tableEstimate{}}
	rows, err := s.Rows(ctx, `
SELECT table_name, mean_partition_size, partitions_count
FROM system.size_estimates
WHERE keyspace_name = ?`, keyspace)
	if err != nil {
		return totals
	}
	for _, r := range rows {
		name := fmt.Sprint(r["table_name"])
		partitions := int64Value(r["partitions_count"])
		bytes := partitions * int64Value(r["mean_partition_size"])
		entry := totals.Tables[name]
		entry.Partitions += partitions
		entry.Bytes += bytes
		totals.Tables[name] = entry
		totals.Partitions += partitions
		totals.Bytes += bytes
	}
	return totals
}

func tableEstimates(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT table_name, range_start, range_end, mean_partition_size, partitions_count
FROM system.size_estimates
WHERE keyspace_name = ?`, keyspace)
	if err != nil {
		return nil, err
	}
	facts, err := clusterFacts(rc.Ctx, s)
	if err != nil {
		return nil, err
	}
	shards, msb := localShardLayout(facts)
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		if fmt.Sprint(r["table_name"]) != table {
			continue
		}
		partitions := int64Value(r["partitions_count"])
		mean := int64Value(r["mean_partition_size"])
		end := int64Value(r["range_end"])
		out = append(out, row{
			"range_start":         fmt.Sprint(r["range_start"]),
			"range_end":           fmt.Sprint(r["range_end"]),
			"partitions_count":    partitions,
			"mean_partition_size": mean,
			"estimated_bytes":     partitions * mean,
			"shard":               shardOf(end, shards, msb),
		})
	}
	return cql.PageRows(rc, out, scanCap)
}

func tableLargePartitions(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT sstable_name, partition_size, partition_key, rows, dead_rows, range_tombstones, compaction_time
FROM system.large_partitions
WHERE keyspace_name = ? AND table_name = ?`, keyspace, table)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		r["keyspace"] = keyspace
		r["table"] = table
	}
	return cql.PageRows(rc, rows, scanCap)
}

func localShardLayout(facts []nodeFacts) (int, uint64) {
	for _, f := range facts {
		if f.Local && f.Shards > 0 {
			return f.Shards, f.MSBIgnore
		}
	}
	for _, f := range facts {
		if f.Shards > 0 {
			return f.Shards, f.MSBIgnore
		}
	}
	return 1, 0
}

// runtimeCounters flattens system.runtime_info into "group.item" keys.
func runtimeCounters(ctx context.Context, s *Session) map[string]float64 {
	out := map[string]float64{}
	rows, err := s.Rows(ctx, `SELECT "group", item, value FROM system.runtime_info`)
	if err != nil {
		return out
	}
	for _, r := range rows {
		out[fmt.Sprint(r["group"])+"."+fmt.Sprint(r["item"])] = floatValue(r["value"])
	}
	return out
}

// latencyProbe measures client round-trip latency for a statement and, less
// often, the coordinator's own duration from a server-side trace.
type latencyProbe struct {
	statement       string
	traceEvery      time.Duration
	lastTrace       time.Time
	coordinatorMS   float64
	haveCoordinator bool
}

func (p *latencyProbe) sample(ctx context.Context, s *Session) (clientMS float64, coordinatorMS float64, ok bool) {
	trace := time.Since(p.lastTrace) >= p.traceEvery
	collector := &traceCollector{}
	query := s.DB.Query(p.statement).WithContext(ctx).Consistency(s.Opts.Consistency).PageSize(1)
	if trace {
		query = query.Trace(collector)
	}
	start := time.Now()
	iter := query.Iter()
	scanned := map[string]any{}
	iter.MapScan(scanned)
	if err := iter.Close(); err != nil {
		return 0, p.coordinatorMS, false
	}
	clientMS = float64(time.Since(start).Microseconds()) / 1000
	if trace {
		p.lastTrace = time.Now()
		if ids := collector.IDs(); len(ids) > 0 {
			if micros, err := traceDuration(ctx, s, ids[len(ids)-1]); err == nil {
				p.coordinatorMS = float64(micros) / 1000
				p.haveCoordinator = true
			}
		}
	}
	return clientMS, p.coordinatorMS, true
}

func (p *latencyProbe) hasCoordinator() bool { return p.haveCoordinator }

// traceDuration reads the coordinator-reported duration of a trace session,
// retrying briefly because the coordinator flushes the row asynchronously.
func traceDuration(ctx context.Context, s *Session, sessionID string) (int64, error) {
	id, err := gocql.ParseUUID(sessionID)
	if err != nil {
		return 0, err
	}
	for attempt := range 5 {
		var duration int
		err := s.DB.Query(`SELECT duration FROM system_traces.sessions WHERE session_id = ?`, id).WithContext(ctx).Consistency(gocql.One).Scan(&duration)
		if err == nil && duration > 0 {
			return int64(duration), nil
		}
		if err != nil && err != gocql.ErrNotFound {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Duration(20*(attempt+1)) * time.Millisecond):
		}
	}
	return 0, gocql.ErrNotFound
}

const metricsInterval = 5 * time.Second

var metricRates = []plugin.RatePair{
	{Counter: "cacheRequestsTotal", Rate: "cacheRequestsPerSec"},
	{Counter: "cacheHitsTotal", Rate: "cacheHitsPerSec"},
	{Counter: "cacheMissesTotal", Rate: "cacheMissesPerSec"},
	{Counter: "compactionBytesTotal", Rate: "compactionBytesPerSec"},
}

// applyRates derives the per-second rates and the cache hit ratio from the
// cumulative counters, then drops the counters the panel does not chart.
func applyRates(rates *plugin.CounterRates, frame map[string]any, at time.Time) {
	rates.Apply(frame, at, metricRates...)
	for _, key := range []string{"cacheRequestsPerSec", "compactionBytesPerSec"} {
		if v, ok := frame[key].(float64); ok {
			frame[key] = round2(v)
		}
	}
	hits, hitsOK := frame["cacheHitsPerSec"].(float64)
	misses, missesOK := frame["cacheMissesPerSec"].(float64)
	if hitsOK && missesOK {
		frame["cacheHitRate"] = round2(percent(hits, hits+misses))
	}
	for _, p := range metricRates {
		delete(frame, p.Counter)
	}
	delete(frame, "cacheHitsPerSec")
	delete(frame, "cacheMissesPerSec")
}

func setCounter(frame map[string]any, key string, counters map[string]float64, name string) {
	if v, ok := counters[name]; ok {
		frame[key] = v
	}
}

func setCacheCounters(frame map[string]any, counters map[string]float64) {
	setCounter(frame, "cacheHitsTotal", counters, "cache.hits")
	setCounter(frame, "cacheMissesTotal", counters, "cache.misses")
}

func compactionBytesTotal(events []compactionEvent) float64 {
	total := float64(0)
	for _, e := range events {
		total += float64(e.BytesOut)
	}
	return total
}

func clusterMetrics(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, err := scyllaSession(rc)
	if err != nil {
		return err
	}
	probe := &latencyProbe{statement: "SELECT release_version FROM system.local", traceEvery: 30 * time.Second}
	var rates plugin.CounterRates
	return plugin.ServeMetrics(rc, client, metricsInterval, func(ctx context.Context, at time.Time) (map[string]any, error) {
		facts, err := clusterFacts(ctx, s)
		if err != nil {
			return nil, err
		}
		frame := clusterFactsFrame(facts)
		counters := runtimeCounters(ctx, s)
		memoryUsed, memoryTotal := counters["memory.used"], counters["memory.total"]
		frame["memoryUsed"] = memoryUsed
		frame["memoryTotal"] = memoryTotal
		frame["memoryPct"] = round2(percent(memoryUsed, memoryTotal))
		cacheUsed, cacheTotal := counters["cache.memory_used"], counters["cache.memory_total"]
		frame["cacheUsed"] = cacheUsed
		frame["cacheTotal"] = cacheTotal
		frame["cachePct"] = round2(percent(cacheUsed, cacheTotal))
		setCounter(frame, "cacheRequestsTotal", counters, "cache.requests_total")
		setCacheCounters(frame, counters)
		if clients, err := clientRows(ctx, s); err == nil {
			frame["clientConnections"] = len(clients)
		}
		if events, err := compactionHistory(ctx, s, "", ""); err == nil {
			frame["compactionBytesTotal"] = compactionBytesTotal(events)
		}
		if clientMS, coordinatorMS, ok := probe.sample(ctx, s); ok {
			frame["probeLatencyMs"] = round2(clientMS)
			if probe.hasCoordinator() {
				frame["coordinatorLatencyMs"] = round2(coordinatorMS)
			}
		}
		applyRates(&rates, frame, at)
		return frame, nil
	})
}

func clusterFactsFrame(facts []nodeFacts) map[string]any {
	up, shards, connections, storageUsed, storageTotal := 0, 0, 0, int64(0), int64(0)
	for _, f := range facts {
		if f.Up {
			up++
		}
		shards += f.Shards
		connections += f.DriverConnections
		storageUsed += f.StorageUsed
		storageTotal += f.StorageTotal
	}
	return map[string]any{
		"nodesUp":           up,
		"shardsTotal":       shards,
		"driverConnections": connections,
		"storageUsed":       storageUsed,
		"storageTotal":      storageTotal,
		"storagePct":        round2(percent(float64(storageUsed), float64(storageTotal))),
	}
}

func tableMetrics(rc *plugin.RequestContext, client plugin.ClientStream) error {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return err
	}
	s, err := scyllaSession(rc)
	if err != nil {
		return err
	}
	probe := &latencyProbe{
		statement:  fmt.Sprintf("SELECT * FROM %s LIMIT 1", sqldb.Qualified(keyspace, table)),
		traceEvery: 30 * time.Second,
	}
	var rates plugin.CounterRates
	return plugin.ServeMetrics(rc, client, metricsInterval, func(ctx context.Context, at time.Time) (map[string]any, error) {
		frame := map[string]any{}
		totals := keyspaceEstimateTotals(ctx, s, keyspace).Tables[table]
		frame["partitions"] = totals.Partitions
		frame["estimatedBytes"] = totals.Bytes
		if totals.Partitions > 0 {
			frame["meanPartitionSize"] = totals.Bytes / totals.Partitions
		} else {
			frame["meanPartitionSize"] = 0
		}
		if large, err := s.Rows(ctx, `
SELECT partition_size FROM system.large_partitions WHERE keyspace_name = ? AND table_name = ?`, keyspace, table); err == nil {
			frame["largePartitions"] = len(large)
		}
		if events, err := compactionHistory(ctx, s, keyspace, table); err == nil {
			addRecentCompactions(frame, events, at.Add(-time.Hour))
			frame["compactionBytesTotal"] = compactionBytesTotal(events)
		}
		setCacheCounters(frame, runtimeCounters(ctx, s))
		if clientMS, coordinatorMS, ok := probe.sample(ctx, s); ok {
			frame["readLatencyMs"] = round2(clientMS)
			if probe.hasCoordinator() {
				frame["coordinatorLatencyMs"] = round2(coordinatorMS)
			}
		}
		applyRates(&rates, frame, at)
		return frame, nil
	})
}

func addRecentCompactions(frame map[string]any, events []compactionEvent, cutoff time.Time) {
	recent, bytesIn, bytesOut := 0, int64(0), int64(0)
	for _, e := range events {
		if e.At.After(cutoff) {
			recent++
			bytesIn += e.BytesIn
			bytesOut += e.BytesOut
		}
	}
	frame["compactionsLastHour"] = recent
	frame["compactionRatio"] = round2(percent(float64(bytesOut), float64(bytesIn)))
}

func statementSummary(statement string) string {
	statement = strings.Join(strings.Fields(statement), " ")
	if len(statement) > 120 {
		return statement[:117] + "..."
	}
	return statement
}
