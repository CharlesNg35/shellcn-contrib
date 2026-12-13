package arangodb

import (
	"strconv"

	driver "github.com/arangodb/go-driver/v2/arangodb"

	"github.com/charlesng35/shellcn-contrib/shared/paging"
	"github.com/charlesng35/shellcn-contrib/shared/reqparam"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	kindDatabase   = "database"
	kindCollection = "collection"
	kindGraph      = "graph"
	kindView       = "view"
	kindAnalyzer   = "analyzer"
	kindFoxx       = "foxx_service"
	kindCluster    = "cluster"
	kindAQLQuery   = "aql_query"
	kindSavedQuery = "saved_query"
)

// databaseParam resolves the target database for a request, defaulting to the
// database configured on the connection.
func databaseParam(rc *plugin.RequestContext, s *Session) string {
	if value := reqparam.Value(rc, "database"); value != "" {
		return value
	}
	return s.opts.Database
}

func collectionScope(rc *plugin.RequestContext) (*Session, string, string, error) {
	s, err := session(rc)
	if err != nil {
		return nil, "", "", err
	}
	database, err := safeDatabaseName(databaseParam(rc, s))
	if err != nil {
		return nil, "", "", err
	}
	collection, err := safeName(reqparam.Value(rc, "collection"), "collection")
	if err != nil {
		return nil, "", "", err
	}
	return s, database, collection, nil
}

func documentScope(rc *plugin.RequestContext) (*Session, string, string, string, error) {
	s, database, collection, err := collectionScope(rc)
	if err != nil {
		return nil, "", "", "", err
	}
	key, err := safeKey(reqparam.Value(rc, "key"))
	if err != nil {
		return nil, "", "", "", err
	}
	return s, database, collection, key, nil
}

func graphScope(rc *plugin.RequestContext) (*Session, string, string, error) {
	s, err := session(rc)
	if err != nil {
		return nil, "", "", err
	}
	database, err := safeDatabaseName(databaseParam(rc, s))
	if err != nil {
		return nil, "", "", err
	}
	name, err := safeName(reqparam.Value(rc, "graph"), "graph")
	if err != nil {
		return nil, "", "", err
	}
	return s, database, name, nil
}

func viewScope(rc *plugin.RequestContext) (*Session, string, string, error) {
	s, err := session(rc)
	if err != nil {
		return nil, "", "", err
	}
	database, err := safeDatabaseName(databaseParam(rc, s))
	if err != nil {
		return nil, "", "", err
	}
	name, err := safeName(reqparam.Value(rc, "view"), "view")
	if err != nil {
		return nil, "", "", err
	}
	return s, database, name, nil
}

// scanCap bounds any listing paged in memory.
const scanCap = plugin.MaxPageLimit * 10

// pageRows applies the grid's search, sort and cursor to an in-memory slice. A
// slice that reaches the scan cap is cut there and paged without a Total, so the
// grid never renders a collection of unbounded size nor a count known to be short.
func pageRows(rc *plugin.RequestContext, rows []row) (plugin.Page[row], error) {
	truncated := len(rows) >= scanCap
	if truncated {
		rows = rows[:scanCap]
	}
	page, err := paging.Rows(rc, rows)
	if err != nil {
		return plugin.Page[row]{}, err
	}
	if truncated {
		page.Total = nil
	}
	return page, nil
}

func replicationFactorText(factor driver.ReplicationFactor) string {
	if factor == driver.ReplicationFactorSatellite {
		return "satellite"
	}
	return strconv.Itoa(int(factor))
}
