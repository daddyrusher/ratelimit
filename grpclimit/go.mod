module github.com/daddyrusher/ratelimit/grpclimit

go 1.27

require (
	github.com/daddyrusher/ratelimit v0.0.0
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/redis/go-redis/v9 v9.24.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

replace github.com/daddyrusher/ratelimit => ../
