package httplimit_test

import (
	"log"
	"net/http"
	"net/netip"

	"github.com/daddyrusher/ratelimit"
	"github.com/daddyrusher/ratelimit/httplimit"
)

func Example() {
	login, err := ratelimit.New(ratelimit.NewMemory(100_000), ratelimit.Policy{
		Name:  "login",
		Limit: ratelimit.PerMinute(5, 5),
	})
	if err != nil {
		log.Fatal(err)
	}
	client := httplimit.ForwardedFor(netip.MustParsePrefix("10.0.0.0/8")) // our load balancers

	mux := http.NewServeMux()
	mux.Handle("POST /login", httplimit.New(login, client)(http.HandlerFunc(
		func(http.ResponseWriter, *http.Request) { /* check the password */ })))
}
