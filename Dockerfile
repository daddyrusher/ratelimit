FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY grpclimit/go.mod grpclimit/go.sum grpclimit/
COPY cmd/demo/go.mod cmd/demo/go.sum cmd/demo/
RUN cd cmd/demo && go mod download
COPY . .
RUN cd cmd/demo && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /demo .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /demo /demo
USER 65532:65532
EXPOSE 8080 8081 9090
ENTRYPOINT ["/demo"]
