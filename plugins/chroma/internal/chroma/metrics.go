package chroma

import (
	"context"
	"net/http"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/decimals"
	"github.com/charlesng35/shellcn-contrib/shared/deref"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const metricsInterval = 5 * time.Second

func serverMetrics(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, sc, err := sessionScope(rc)
	if err != nil {
		return err
	}
	return plugin.ServeMetrics(rc, client, metricsInterval, func(ctx context.Context, at time.Time) (map[string]any, error) {
		return serverFrame(ctx, s, sc, at)
	})
}

func serverFrame(ctx context.Context, s *Session, sc scope, at time.Time) (row, error) {
	var beat map[string]any
	if err := s.do(ctx, http.MethodGet, "/heartbeat", nil, nil, &beat); err != nil {
		return nil, err
	}
	frame := row{"heartbeatMs": decimals.Round(float64(time.Since(at).Microseconds())/1000, 3)}
	if databases, err := s.databases(ctx, sc.Tenant); err == nil {
		frame["databases"] = len(databases)
	}
	if total, err := s.collectionCount(ctx, sc); err == nil {
		frame["collections"] = total
	}
	var collections []collection
	if err := s.do(ctx, http.MethodGet, sc.collectionsPath(), nil, nil, &collections); err == nil {
		records, vectorBytes, widest := 0, 0, 0
		for _, col := range collections {
			count, err := s.count(ctx, sc, col.ID)
			if err != nil {
				continue
			}
			records += count
			if col.Dimension != nil {
				vectorBytes += count * *col.Dimension * 4
				widest = max(widest, *col.Dimension)
			}
		}
		frame["records"] = records
		frame["vectorBytes"] = vectorBytes
		frame["maxDimension"] = widest
	}
	var checks struct {
		MaxBatchSize int `json:"max_batch_size"`
	}
	if err := s.do(ctx, http.MethodGet, "/pre-flight-checks", nil, nil, &checks); err == nil {
		frame["maxBatchSize"] = checks.MaxBatchSize
	}
	return frame, nil
}

func collectionMetrics(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, sc, col, err := collectionOf(rc)
	if err != nil {
		return err
	}
	return plugin.ServeMetrics(rc, client, metricsInterval, func(ctx context.Context, _ time.Time) (map[string]any, error) {
		return collectionFrame(ctx, s, sc, col.ID)
	})
}

func collectionFrame(ctx context.Context, s *Session, sc scope, id string) (row, error) {
	col, err := s.getCollection(ctx, sc, id)
	if err != nil {
		return nil, err
	}
	frame := row{"version": col.Version, "logPosition": col.LogPosition}
	if count, err := s.count(ctx, sc, id); err == nil {
		frame["records"] = count
	}
	if col.Dimension != nil {
		frame["dimension"] = *col.Dimension
		if count, ok := frame["records"].(int); ok {
			frame["vectorBytes"] = count * *col.Dimension * 4
		}
	}
	if params := col.params(); params != nil {
		frame["efSearch"] = deref.Value(params.EFSearch)
		frame["maxNeighbors"] = deref.Value(params.MaxNeighbors)
	}
	// Indexing status only exists on distributed Chroma; a single-node server
	// answers "not implemented", so the usage row simply stays empty there.
	var status struct {
		Progress float64 `json:"op_indexing_progress"`
		Indexed  int64   `json:"num_indexed_ops"`
		Total    int64   `json:"total_ops"`
	}
	if err := s.do(ctx, http.MethodGet, sc.collectionPath(id)+"/indexing_status", nil, nil, &status); err == nil && status.Total > 0 {
		frame["indexPct"] = decimals.Round(status.Progress*100, 2)
		frame["indexedOps"] = status.Indexed
		frame["totalOps"] = status.Total
	}
	return frame, nil
}
