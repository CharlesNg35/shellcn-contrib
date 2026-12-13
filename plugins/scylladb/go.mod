module github.com/charlesng35/shellcn-contrib/plugins/scylladb

go 1.26.12

replace github.com/charlesng35/shellcn-contrib/shared => ../../shared

// ScyllaDB ships its shard-aware CQL driver as a fork that keeps the upstream
// import path, so it is consumed through a module replacement.
replace github.com/gocql/gocql => github.com/scylladb/gocql v1.18.3

require (
	github.com/charlesng35/shellcn-contrib/shared v0.0.0-00010101000000-000000000000
	github.com/charlesng35/shellcn/sdk v0.1.26
	github.com/gocql/gocql v1.7.0
	github.com/google/uuid v1.6.0
)

require (
	github.com/fatih/color v1.13.0 // indirect
	github.com/gabriel-vasile/mimetype v1.4.13 // indirect
	github.com/go-playground/locales v0.14.1 // indirect
	github.com/go-playground/universal-translator v0.18.1 // indirect
	github.com/go-playground/validator/v10 v10.30.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/hashicorp/go-hclog v1.6.3 // indirect
	github.com/hashicorp/go-plugin v1.8.0 // indirect
	github.com/hashicorp/yamux v0.1.2 // indirect
	github.com/klauspost/compress v1.18.6 // indirect
	github.com/leodido/go-urn v1.4.0 // indirect
	github.com/mattn/go-colorable v0.1.12 // indirect
	github.com/mattn/go-isatty v0.0.17 // indirect
	github.com/oklog/run v1.1.0 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
	google.golang.org/grpc v1.83.2 // indirect
	google.golang.org/protobuf v1.36.12-0.20260120151049-f2248ac996af // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
)

replace github.com/charlesng35/shellcn/sdk => /tmp/claude-1000/-home-ubuntu-projects-charlesng-shellcn/598a1b93-44ed-4bfd-86e9-e43056523f5f/scratchpad/shellcn-sdk/sdk
