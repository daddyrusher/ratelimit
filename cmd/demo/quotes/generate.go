// Package quotes is the gRPC API of the demo.
package quotes

//go:generate docker run --rm --user 0 -v .:/work -w /work golang:1.27.5-alpine sh -c "apk add -q protoc protobuf-dev && export GOBIN=/usr/local/bin && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1 && protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative quotes.proto"
