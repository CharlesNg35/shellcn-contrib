# ShellCN contrib plugins

ShellCN-maintained external plugins for
[ShellCN](https://github.com/CharlesNg35/shellcn).

This repo collects plugins maintained by the ShellCN team. They are useful, but
not core enough to ship inside the gateway binary. Outside contributors can send
PRs here, but independent plugin authors should usually keep their plugin in
their own repo and submit only the Marketplace manifest to
[shellcn-plugin-registry](https://github.com/CharlesNg35/shellcn-plugin-registry).

Each plugin here is still a normal ShellCN plugin: one Go module, one command,
one protocol, and one release binary.

## How this repo fits

| Repo                                                                              | Purpose                                          |
| --------------------------------------------------------------------------------- | ------------------------------------------------ |
| [shellcn](https://github.com/CharlesNg35/shellcn)                                 | The gateway, SDK, and small built-in plugin set. |
| [shellcn-contrib](https://github.com/CharlesNg35/shellcn-contrib)                 | Source code for first-party external plugins.    |
| [shellcn-plugin-registry](https://github.com/CharlesNg35/shellcn-plugin-registry) | Marketplace registry consumed by the gateway.    |
| [shellcn-plugin-starter](https://github.com/CharlesNg35/shellcn-plugin-starter)   | Template for writing a new plugin.               |

## Repository layout

```text
plugins/
  surrealdb/
    go.mod
    cmd/shellcn-plugin-surrealdb/main.go
    internal/surrealdb/
    README.md
  mssql/
    go.mod
    cmd/shellcn-plugin-mssql/main.go
    internal/mssql/
    README.md

shared/
  helper module used by maintained plugins

scripts/
  maintenance scripts used by CI and local development
```

Each directory under `plugins/` is a complete plugin project. Build it from that
directory:

```sh
cd plugins/surrealdb
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
  -o shellcn-plugin-surrealdb ./cmd/shellcn-plugin-surrealdb
```

Copy the binary into the gateway plugin directory, restart ShellCN, then enable
it under **Settings -> Protocols**.

## Releasing a plugin

Plugins are versioned independently. The release version is the `Version` in
the plugin's manifest: bump it and commit first, then tag releases as:

```text
<plugin-name>-v<version>
```

Example:

```sh
git tag surrealdb-v0.1.0
git push origin surrealdb-v0.1.0
```

`make tag` creates the tag interactively and refuses a version that differs
from the manifest; the release workflow checks the same thing. It then builds
that plugin for the supported gateway platforms and uploads binaries plus
`checksums.txt` to the GitHub Release.

After the release exists, add or update the plugin manifest in
[shellcn-plugin-registry](https://github.com/CharlesNg35/shellcn-plugin-registry). Once merged,
the plugin becomes installable from the in-app Marketplace.

## Local maintenance

Run checks across every plugin:

```sh
make fmt
make lint
make test
```

`make lint` runs [golangci-lint](https://golangci-lint.run) v2 with the root
`.golangci.yml` in every module, then checks for code duplicated across modules.
`make test` also checks that the plugin table below matches the manifests;
`make readme` regenerates it.

Run a plugin's integration test against Docker:

```sh
cd plugins/qdrant
SHELLCN_QDRANT_INTEGRATION=1 go test ./...
```

Or point it at an existing service with the plugin-specific endpoint variable
documented in that plugin's README.

Build one plugin:

```sh
make build PLUGIN=surrealdb
```

## Plugins in this repo

Generated from each plugin's manifest by `./scripts/readme-plugins.sh`; CI fails
when it is out of date.

<!-- plugins:start -->
| Category | Plugin | Version | Description |
| -------- | ------ | ------- | ----------- |
| Cloud | [Cloudflare](plugins/cloudflare) | 0.2.0 | Cloudflare cockpit for accounts, zones, DNS, cache purge, tunnels, WAF/rulesets, page rules, certificates, Workers routes, settings, and API exploration. |
| Databases | [ArangoDB](plugins/arangodb) | 0.2.0 | Multi-model ArangoDB cockpit: databases, collections, document CRUD, AQL console, named-graph explorer, ArangoSearch views, analyzers, Foxx services, and cluster/shard health. |
| Databases | [Cassandra](plugins/cassandra) | 0.2.0 | Apache Cassandra cockpit with keyspaces, tables, materialized views, indexes, user-defined types, functions, CQL editor, and safety controls. |
| Databases | [Chroma](plugins/chroma) | 0.2.0 | Chroma vector database cockpit: tenants, databases, collections, record CRUD, similarity search, embedding projection, and distance-space comparison. |
| Databases | [ClickHouse](plugins/clickhouse) | 0.2.0 | ClickHouse cockpit with databases, tables, views, dictionaries, mutations, merges, processes, users, SQL editor, DDL helpers, and safety controls. |
| Databases | [CockroachDB](plugins/cockroachdb) | 0.2.0 | CockroachDB cockpit with databases, schemas, table data, ranges, nodes, jobs, sessions, queries, SQL editor, DDL helpers, and safety controls. |
| Databases | [Couchbase](plugins/couchbase) | 0.2.0 | Couchbase Server cockpit: buckets, scopes and collections, JSON documents, SQL++ with an index advisor, live cluster and DCP metrics, a data map, and XDCR activity. |
| Databases | [CouchDB](plugins/couchdb) | 0.2.0 | Apache CouchDB cockpit: databases, document CRUD with revision and conflict tooling, Mango queries, map/reduce views, replication and the live changes feed. |
| Databases | [DuckDB](plugins/duckdb) | 0.2.0 | Query local Parquet/CSV/JSON files with DuckDB, entirely in the browser. Files are never uploaded. |
| Databases | [DynamoDB](plugins/dynamodb) | 0.2.0 | DynamoDB cockpit with tables, indexes, items, backups, TTL, tags, PartiQL, and guarded item/table operations. |
| Databases | [etcd](plugins/etcd) | 0.2.0 | etcd v3 browser with a namespaced key tree, typed value editing, leases, cluster members, RBAC users and roles, a live watch stream, and maintenance. |
| Databases | [Memcached](plugins/memcached) | 0.2.0 | Memcached workspace with an LRU key browser, live cache metrics, a slab allocation map, segmented-LRU and connection statistics, a watcher activity feed, and an audited command console. |
| Databases | [Microsoft SQL Server](plugins/mssql) | 0.2.0 | SQL Server cockpit with databases, schemas, table data, views, procedures, users, jobs, T-SQL editor, DDL helpers, and safety controls. |
| Databases | [Milvus](plugins/milvus) | 0.2.0 | Milvus vector database cockpit: collections, partitions, schema design, similarity search, embedding projection, index builds and RBAC. |
| Databases | [Neo4j](plugins/neo4j) | 0.2.0 | Neo4j graph cockpit with databases, labels, relationship types, graph visualization, schema, Cypher editor, and guarded graph mutations. |
| Databases | [Oracle Database](plugins/oracle) | 0.2.0 | Oracle cockpit with schemas, tables, views, procedures, packages, sequences, users, tablespaces, sessions, SQL editor, DDL helpers, and safety controls. |
| Databases | [ScyllaDB](plugins/scylladb) | 0.2.0 | ScyllaDB cockpit: keyspaces and tables, editable CQL grids, a CQL console, a live token-ring and shard-per-core topology map, per-table compaction/cache/latency metrics, nodetool-style cluster status, and a CQL tracing viewer. |
| Databases | [Snowflake](plugins/snowflake) | 0.2.0 | Snowflake cockpit with databases, schemas, tables, views, warehouses, roles, grants, users, stages, pipes, tasks, streams, query history, credit metrics, and a SQL editor. |
| Databases | [SQLite](plugins/sqlite) | 0.2.0 | Open and query local SQLite database files entirely in the browser — the file is never uploaded. |
| Databases | [SurrealDB](plugins/surrealdb) | 0.2.0 | Explore, query, and manage a SurrealDB namespace/database. |
| Databases | [Trino](plugins/trino) | 0.2.0 | Trino cockpit with catalogs, schemas, tables and views, bounded data grids, SQL editor with live query stats, cluster nodes, running queries with kill, and session properties. |
| DevOps & CI | [Notebook](plugins/notebook) | 0.2.0 | Agent-hosted Docker sandbox running JupyterLab through a connection-scoped web proxy. |
| DevOps & CI | [VS Code](plugins/vscode) | 0.2.0 | Agent-hosted Docker sandbox running code-server through a connection-scoped web proxy. |
| Files & storage | [MinIO](plugins/minio) | 0.2.0 | File browser for MinIO and MinIO-compatible buckets. |
| Files & storage | [NFS](plugins/nfs) | 0.2.0 | File browser for NFSv3 exports. |
| Messaging | [Apache Pulsar](plugins/pulsar) | 0.2.0 | Pulsar browser for tenants, namespaces, topics, subscriptions, producers, consumers, schemas, message browsing, live tailing, and publishing. |
| Messaging | [Kafka](plugins/kafka) | 0.2.0 | Kafka cluster browser with brokers, topics, partitions, recent messages, consumer groups, offsets, and producers. |
| Messaging | [MQTT](plugins/mqtt) | 0.2.0 | MQTT broker client with live subscriptions, publishing, retained-message browsing, a topic tree, $SYS metrics, and EMQX management tables. |
| Messaging | [NATS](plugins/nats) | 0.2.0 | NATS and JetStream browser with server info, streams, consumers, stored messages, and publishing. |
| Messaging | [RabbitMQ](plugins/rabbitmq) | 0.2.0 | RabbitMQ management for queues, exchanges, bindings, consumers, message inspection, and publishing. |
| Observability | [Grafana Loki](plugins/loki) | 0.2.0 | Loki log cockpit with labels, label values, streams, LogQL range queries, and build/status details. |
| Observability | [InfluxDB](plugins/influxdb) | 0.2.0 | InfluxDB cockpit for v3, v2, and v1 time-series APIs with database/bucket browsing, measurements, schema, data preview, queries, and line protocol writes. |
| Observability | [Jaeger](plugins/jaeger) | 0.2.0 | Jaeger tracing cockpit with services, operations, trace search, and trace detail inspection. |
| Observability | [Prometheus](plugins/prometheus) | 0.2.0 | Prometheus cockpit with PromQL query, targets, alerts, rules, labels, metric metadata, series, status, live overview metrics, and gated admin operations. |
| Orchestration | [Consul](plugins/consul) | 0.2.0 | HashiCorp Consul cockpit: hierarchical KV browsing and editing, catalog services and nodes, health checks, sessions, prepared queries, service-mesh intentions, and ACL tokens, policies, and roles. |
| Orchestration | [Nomad](plugins/nomad) | 0.2.0 | HashiCorp Nomad workload orchestrator: jobs, allocations, clients, deployments, live logs, and exec. |
| Search | [Apache Solr](plugins/solr) | 0.2.0 | Apache Solr cockpit with cores, documents, schema fields, JSON queries, config, ping, commit, optimize, and CoreAdmin operations. |
| Search | [Elasticsearch](plugins/elasticsearch) | 0.2.0 | Elasticsearch cockpit with cluster health, indices, mappings, settings, shards, documents, JSON DSL search, and document/index operations. |
| Search | [Meilisearch](plugins/meilisearch) | 0.2.0 | Meilisearch cockpit with indexes, documents, JSON search, settings, tasks, keys, dumps, and snapshots. |
| Search | [OpenSearch](plugins/opensearch) | 0.2.0 | OpenSearch cockpit with cluster health, indices, mappings, settings, shards, documents, JSON DSL search, and OpenSearch-compatible index operations. |
| Search | [Pinecone](plugins/pinecone) | 0.2.0 | Pinecone cockpit: serverless and pod indexes, index configuration and stats, namespaces, vector browsing and CRUD, metadata-filtered similarity search, and backup collections. |
| Search | [Qdrant](plugins/qdrant) | 0.2.0 | Qdrant vector database cockpit with collections, collection details, point browsing, payload inspection, and JSON vector queries. |
| Search | [Typesense](plugins/typesense) | 0.2.0 | Typesense cockpit with collections, schemas, documents, search, aliases, synonyms, overrides, keys, metrics, and stats. |
| Search | [Weaviate](plugins/weaviate) | 0.2.0 | Weaviate cockpit: collection schema, object CRUD, GraphQL and vector/hybrid search, cross-reference graphs, embedding projection, shards, tenants, and backups. |
| Security | [HashiCorp Vault](plugins/vault) | 0.2.0 | Vault browser for secret engines, KV v1 and v2 secrets with versions and metadata, auth methods, policies, tokens, leases, namespaces, and audit devices. |
| Shell & terminal | [Telnet](plugins/telnet) | 0.2.0 | Legacy Telnet terminal access. |
<!-- plugins:end -->

## License

See each plugin directory. Unless a plugin states otherwise, it follows the main
[ShellCN](https://github.com/CharlesNg35/shellcn) project license.
