package psphttp

import (
	"crypto/rand"
	"os"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/skolldire/go-engine/ratelimit/redis"
)

func TestRedisQuotaSharedAcrossReplicas(t *testing.T) {
	addr := os.Getenv("PAYOUT_TEST_REDIS")
	if addr == "" {
		t.Skip("PAYOUT_TEST_REDIS is required")
	}
	cfg := redis.Config{Namespace: "payout-test-" + rand.Text(), Burst: 1, RefillInterval: 30 * time.Second}
	limiters := make([]*redis.Limiter, 2)
	for i := range limiters {
		c := goredis.NewClient(&goredis.Options{Addr: addr, MaxRetries: -1})
		t.Cleanup(func() { _ = c.Close() })
		var err error
		limiters[i], err = redis.New(cfg, redis.Dependencies{Client: c})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		i    int
		p    string
		want bool
	}{{0, "psp-a", true}, {1, "psp-a", false}, {1, "psp-b", true}} {
		got, err := limiters[test.i].Allow(t.Context(), test.p, 1)
		if err != nil || got.Allowed != test.want {
			t.Fatalf("%+v: %+v %v", test, got, err)
		}
	}
}
