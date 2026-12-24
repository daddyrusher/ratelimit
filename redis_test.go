package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const redisImage = "redis:8.8.6-alpine"

// redisAddr starts one Redis for all tests of the package.
var redisAddr = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        redisImage,
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForLog("Ready to accept connections"),
		},
		Started: true,
	})
	if err != nil {
		return "", err
	}
	return c.Endpoint(ctx, "")
})

func addr(t testing.TB) string {
	t.Helper()
	a, err := redisAddr()
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func newClient(t testing.TB, addr string) *redis.Client {
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func newRedis(t testing.TB, client redis.UniversalClient, options RedisOptions) *Redis {
	t.Helper()
	r, err := NewRedis(client, options)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// patient is for tests that are not about slow replies.
var patient = RedisOptions{Timeout: 5 * time.Second}

// TestScriptDecidesLikeGCRA feeds both implementations the same moments.
func TestScriptDecidesLikeGCRA(t *testing.T) {
	// The clock of the test replaces the one of Redis. Keys must not expire by
	// the real clock meanwhile, TestIdleKeysDisappearFromRedis is about that.
	const clock = "redis.call('TIME')"
	const expiry = ", 'PX', math.ceil((value - now) / 8000)"
	if strings.Count(gcraSource, clock) != 1 || strings.Count(gcraSource, expiry) != 1 {
		t.Fatal("the script does not look the way this test changes it")
	}
	script := redis.NewScript(strings.NewReplacer(clock, "{ARGV[4], ARGV[5]}", expiry, "").Replace(gcraSource))
	client := newClient(t, addr(t))
	random := rand.New(rand.NewPCG(1, 2))

	for _, limit := range []Limit{PerSecond(10, 5), PerSecond(3, 100), PerSecond(30_000, 7), PerMinute(7, 1), PerSecond(1_000_000, 1000)} {
		key := fmt.Sprintf("same:%+v", limit)
		if err := client.Del(t.Context(), key).Err(); err != nil { // left by -count
			t.Fatal(err)
		}
		seconds, micros := time.Now().Unix(), int64(0)
		var tat int64
		for step := range 400 {
			micros += random.Int64N(limit.interval()/4 + 2)
			seconds, micros = seconds+micros/1_000_000, micros%1_000_000
			now := (seconds-1767225600)*8_000_000 + micros*8
			n := random.IntN(min(limit.Burst, 5)) + 1

			var want Decision
			tat, want = gcra(tat, now, limit.interval(), int64(limit.Burst), int64(n))
			reply, err := script.Run(t.Context(), client, []string{key}, limit.interval(), limit.Burst, n, seconds, micros).Int64Slice()
			if err != nil {
				t.Fatal(err)
			}
			got := Decision{reply[0] == 1, int(reply[1]), fromTicks(reply[2]), fromTicks(reply[3])}
			if got != want {
				t.Fatalf("%+v, step %d: redis says %+v, gcra %+v", limit, step, got, want)
			}
		}
	}
}

func TestReplicasShareOneLimit(t *testing.T) {
	limit := PerSecond(200, 50)
	allowed, elapsed := hammer(t, limit, func() Store { return newRedis(t, newClient(t, addr(t)), patient) }, time.Second)
	checkTotal(t, limit, allowed, elapsed, 0)
}

// hammer sends far more requests than the limit from five replicas.
func hammer(t *testing.T, limit Limit, replica func() Store, during time.Duration) (allowed int, elapsed time.Duration) {
	t.Helper()
	var stores []Store
	for range 5 {
		stores = append(stores, replica()) // may have to start Redis first
	}
	var total atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for _, store := range stores {
		for range 4 {
			wg.Go(func() {
				for time.Since(start) < during {
					d, err := store.Take(t.Context(), "hammer:"+t.Name(), limit, 1)
					if err != nil {
						t.Error(err)
						return
					}
					if d.Allowed {
						total.Add(1)
					}
				}
			})
		}
	}
	wg.Wait()
	return int(total.Load()), time.Since(start)
}

func checkTotal(t *testing.T, limit Limit, allowed int, elapsed time.Duration, extra int) {
	t.Helper()
	most := limit.Burst + int(elapsed*time.Duration(limit.Rate)/limit.Period) + 1
	t.Logf("%d passed in %v, limit is %d", allowed, elapsed, most)
	if allowed > most+extra {
		t.Errorf("%d passed, want at most %d", allowed, most+extra)
	}
	if allowed < most*3/4 { // a busy machine may not send enough requests in time
		t.Errorf("only %d passed, want about %d", allowed, most)
	}
}

func TestIdleKeysDisappearFromRedis(t *testing.T) {
	client := newClient(t, addr(t))
	store := newRedis(t, client, patient)
	take(t, store, "idle", PerSecond(10, 5), 2) // refills within 200ms
	ttl, err := client.PTTL(t.Context(), "idle").Result()
	if err != nil || ttl <= 0 || ttl > 200*time.Millisecond {
		t.Fatalf("got TTL %v, %v, want at most 200ms", ttl, err)
	}
}

func TestNewRedisRefusesUnsafeClients(t *testing.T) {
	for name, options := range map[string]*redis.Options{
		"retries by default": {ContextTimeoutEnabled: true},
		"ignores deadlines":  {MaxRetries: -1},
	} {
		client := redis.NewClient(options)
		if _, err := NewRedis(client, RedisOptions{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
		_ = client.Close()
	}
}

func TestLostReplyCountsOnce(t *testing.T) {
	proxy := newProxy(t, addr(t))
	store := newRedis(t, newClient(t, proxy.addr()), patient)
	direct := newRedis(t, newClient(t, addr(t)), patient)
	limit := Limit{Rate: 1, Period: time.Hour, Burst: 10}

	take(t, store, "lost", limit, 1)
	proxy.loseNextReply.Store(true)
	if d, err := store.Take(t.Context(), "lost", limit, 1); err == nil {
		t.Fatalf("got %+v, want an error", d)
	}
	// 10 - first - lost - this one
	if d := take(t, direct, "lost", limit, 1); d.Remaining != 7 {
		t.Fatalf("%d remaining, want 7", d.Remaining)
	}
}

func TestFrozenRedisDelaysOnlyAFewRequests(t *testing.T) {
	proxy := newProxy(t, addr(t))
	options := RedisOptions{Timeout: 50 * time.Millisecond, Pause: 200 * time.Millisecond}
	store := newRedis(t, newClient(t, proxy.addr()), options)
	limit := PerSecond(1000, 1000)
	take(t, store, "frozen", limit, 1)

	proxy.frozen.Store(true)
	for i := range failuresBeforePause {
		start := time.Now()
		if _, err := store.Take(t.Context(), "frozen", limit, 1); err == nil {
			t.Fatal("a frozen redis answered")
		}
		if waited := time.Since(start); waited > 150*time.Millisecond {
			t.Fatalf("request %d waited %v", i, waited)
		}
	}
	start := time.Now()
	for range 1000 {
		if _, err := store.Take(t.Context(), "frozen", limit, 1); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("got %v, want ErrUnavailable", err)
		}
	}
	if waited := time.Since(start); waited > 50*time.Millisecond {
		t.Fatalf("1000 requests waited %v during the pause", waited)
	}

	proxy.frozen.Store(false)
	proxy.closeAll()
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		if _, err := store.Take(t.Context(), "frozen", limit, 1); err == nil {
			break
		}
		if time.Since(start) > 3*time.Second {
			t.Fatal("redis is back but still not asked")
		}
	}
}

func TestOnlyOneRequestProbesAfterAPause(t *testing.T) {
	proxy := newProxy(t, addr(t))
	proxy.frozen.Store(true)
	store := newRedis(t, newClient(t, proxy.addr()), RedisOptions{Timeout: 100 * time.Millisecond, Pause: 300 * time.Millisecond})
	limit := PerSecond(1, 1)
	for range failuresBeforePause {
		_, _ = store.Take(t.Context(), "probe", limit, 1)
	}
	time.Sleep(350 * time.Millisecond)
	var asked atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if _, err := store.Take(t.Context(), "probe", limit, 1); !errors.Is(err, ErrUnavailable) {
				asked.Add(1)
			}
		})
	}
	wg.Wait()
	if got := asked.Load(); got != 1 {
		t.Fatalf("%d requests asked a frozen redis, want 1", got)
	}
}

func TestRequestsDoNotQueueUpForASlowRedis(t *testing.T) {
	proxy := newProxy(t, addr(t))
	proxy.frozen.Store(true)
	store := newRedis(t, newClient(t, proxy.addr()), RedisOptions{Timeout: 300 * time.Millisecond, MaxInFlight: 5})
	var refused atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if _, err := store.Take(t.Context(), "queue", PerSecond(1, 1), 1); errors.Is(err, ErrUnavailable) {
				refused.Add(1)
			}
		})
	}
	wg.Wait()
	if got := refused.Load(); got != 45 {
		t.Fatalf("%d of 50 were refused at once, want 45", got)
	}
}

// TestUnreachableClusterDelaysOnlyAFewRequests is about a process that starts
// while the cluster is down, so that the client does not know its layout.
func TestUnreachableClusterDelaysOnlyAFewRequests(t *testing.T) {
	silent, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0") // connects but never replies
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close() }()
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{silent.Addr().String()}, ContextTimeoutEnabled: true})
	defer func() { _ = client.Close() }()
	store := newRedis(t, client, RedisOptions{Timeout: 300 * time.Millisecond, Pause: time.Minute, MaxInFlight: 5})

	ask := func() (unavailable int32) {
		var refused atomic.Int32
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if _, err := store.Take(t.Context(), "cold", PerSecond(1, 1), 1); errors.Is(err, ErrUnavailable) {
					refused.Add(1)
				}
			})
		}
		wg.Wait()
		return refused.Load()
	}
	if got := ask(); got != 45 {
		t.Fatalf("%d of 50 were refused at once, want 45", got)
	}
	start := time.Now()
	if got := ask(); got != 50 {
		t.Fatalf("%d of 50 were refused during the pause, want all", got)
	}
	if waited := time.Since(start); waited > 150*time.Millisecond {
		t.Fatalf("requests waited %v during the pause", waited)
	}
}

func TestImpatientCallersDoNotPauseRedis(t *testing.T) {
	proxy := newProxy(t, addr(t))
	store := newRedis(t, newClient(t, proxy.addr()), patient)
	limit := PerSecond(1000, 1000)
	take(t, store, "impatient", limit, 1)
	proxy.frozen.Store(true)
	for range 2 * failuresBeforePause {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, _ = store.Take(ctx, "impatient", limit, 1)
		cancel()
	}
	proxy.frozen.Store(false)
	proxy.closeAll()
	if _, err := store.Take(t.Context(), "impatient", limit, 1); errors.Is(err, ErrUnavailable) {
		t.Fatal("callers that gave up made the store stop asking redis")
	}
}

// startCluster runs three masters with a replica each in one container.
func startCluster(t *testing.T) (*redis.ClusterClient, testcontainers.Container) {
	t.Helper()
	const script = `
for p in 7000 7001 7002 7003 7004 7005; do
  redis-server --port $p --cluster-enabled yes --cluster-config-file $p.conf --cluster-node-timeout 1000 --cluster-require-full-coverage no \
    --save '' --protected-mode no --daemonize yes
done
until redis-cli -p 7005 ping; do sleep 0.1; done
redis-cli --cluster create 127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 127.0.0.1:7004 127.0.0.1:7005 \
  --cluster-replicas 1 --cluster-yes
count() { for p in 7000 7001 7002 7003 7004 7005; do redis-cli -p $p $1; done | grep -c "$2"; }
until [ "$(count 'cluster info' cluster_state:ok)" = 6 ]; do sleep 0.1; done
until [ "$(count 'info replication' master_link_status:up)" = 3 ]; do sleep 0.1; done
echo cluster is ready
sleep infinity`
	c, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        redisImage,
			ExposedPorts: []string{"7000/tcp", "7001/tcp", "7002/tcp", "7003/tcp", "7004/tcp", "7005/tcp"},
			Cmd:          []string{"sh", "-c", script},
			WaitingFor:   wait.ForLog("cluster is ready").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	// The nodes know each other by addresses inside the container.
	mapped := map[string]string{}
	for _, port := range []string{"7000", "7001", "7002", "7003", "7004", "7005"} {
		outside, err := c.PortEndpoint(t.Context(), port+"/tcp", "")
		if err != nil {
			t.Fatal(err)
		}
		mapped["127.0.0.1:"+port] = outside
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                 []string{"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"},
		ContextTimeoutEnabled: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, network, mapped[addr])
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client, c
}

func TestClusterKeepsTheLimitAndSurvivesLosingAMaster(t *testing.T) {
	client, container := startCluster(t)
	limit := PerSecond(200, 50)
	allowed, elapsed := hammer(t, limit, func() Store { return newRedis(t, client, patient) }, time.Second)
	checkTotal(t, limit, allowed, elapsed, 0)

	const key = "failover"
	store := newRedis(t, client, RedisOptions{Timeout: 200 * time.Millisecond, Pause: 100 * time.Millisecond})
	master, err := client.MasterForKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(master.Options().Addr)
	other := ""
	for i := 0; other == ""; i++ {
		candidate := fmt.Sprintf("other%d", i)
		if m, err := client.MasterForKey(t.Context(), candidate); err != nil {
			t.Fatal(err)
		} else if m.Options().Addr != master.Options().Addr {
			other = candidate
		}
	}

	start := time.Now()
	allowed = 0
	var killed, recovered time.Time
	for time.Since(start) < 20*time.Second {
		if _, err := store.Take(t.Context(), other, limit, 1); err != nil {
			t.Errorf("a client of another master suffers: %v", err)
		}
		d, err := store.Take(t.Context(), key, limit, 1)
		switch {
		case err == nil && d.Allowed:
			allowed++
		case err != nil:
			time.Sleep(5 * time.Millisecond)
		}
		if killed.IsZero() && time.Since(start) > 500*time.Millisecond {
			killed = time.Now()
			if out, err := exec.CommandContext(t.Context(), "docker", "exec", container.GetContainerID(),
				"redis-cli", "-p", port, "shutdown", "nosave").CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
		}
		if err == nil && !killed.IsZero() && time.Since(killed) > time.Second && recovered.IsZero() {
			recovered = time.Now()
		}
		if !recovered.IsZero() && time.Since(recovered) > time.Second {
			break
		}
	}
	if recovered.IsZero() {
		t.Fatal("no answers after the master was lost")
	}
	// The replica may not have received the last writes, at worst a whole burst.
	most := 2*limit.Burst + int(time.Since(start).Seconds()*float64(limit.Rate)) + 1
	t.Logf("answers again %v after losing the master, %d passed, limit is %d", recovered.Sub(killed), allowed, most)
	if allowed > most {
		t.Fatalf("%d passed, want at most %d", allowed, most)
	}
}

// proxy stands between a client and Redis and breaks the network on demand.
type proxy struct {
	listener      net.Listener
	target        string
	frozen        atomic.Bool // swallow replies
	loseNextReply atomic.Bool // close the connection instead of replying

	mu    sync.Mutex
	conns []net.Conn
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	l, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{listener: l, target: target}
	t.Cleanup(func() { _ = l.Close(); p.closeAll() })
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			server, err := new(net.Dialer).DialContext(context.Background(), "tcp", p.target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(server, client) }()
			go p.reply(client, server)
		}
	}()
	return p
}

func (p *proxy) reply(client, server net.Conn) {
	buffer := make([]byte, 32<<10)
	for {
		n, err := server.Read(buffer)
		if err != nil || p.loseNextReply.CompareAndSwap(true, false) {
			_ = client.Close()
			_ = server.Close()
			return
		}
		if p.frozen.Load() {
			continue
		}
		if _, err := client.Write(buffer[:n]); err != nil {
			return
		}
	}
}

func (p *proxy) addr() string { return p.listener.Addr().String() }

func (p *proxy) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// TestDocumentedPermissionsAreEnough uses the ACL rule from the README.
func TestDocumentedPermissionsAreEnough(t *testing.T) {
	admin := newClient(t, addr(t))
	if err := admin.Do(t.Context(), "ACL", "SETUSER", "limiter", "on", ">secret", "resetkeys", "~api:*",
		"-@all", "+evalsha", "+eval", "+get", "+set", "+time").Err(); err != nil {
		t.Fatal(err)
	}
	if err := admin.ScriptFlush(t.Context()).Err(); err != nil { // the first call has to load the script
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr(t), Username: "limiter", Password: "secret", MaxRetries: -1, ContextTimeoutEnabled: true})
	defer func() { _ = client.Close() }()
	l := newLimiter(t, newRedis(t, client, patient), Policy{Name: "api", Limit: PerMinute(1, 1), Fallback: Refuse()})
	if d := l.Allow(t.Context(), "a"); !d.Allowed {
		t.Fatalf("got %+v, want the first request to pass", d)
	}
}
