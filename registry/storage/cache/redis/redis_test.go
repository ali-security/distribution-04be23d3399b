package redis

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/distribution"
	"github.com/docker/distribution/registry/storage/cache/cachecheck"
	"github.com/garyburd/redigo/redis"
	"github.com/opencontainers/go-digest"
)

var redisAddr string

func init() {
	flag.StringVar(&redisAddr, "test.registry.storage.cache.redis.addr", "", "configure the address of a test instance of redis")
}

// liveRedisPool returns a pool connected to the test instance of redis with a
// flushed database. The test is skipped when no instance is configured.
func liveRedisPool(t *testing.T) *redis.Pool {
	if redisAddr == "" {
		// fallback to an environement variable
		redisAddr = os.Getenv("TEST_REGISTRY_STORAGE_CACHE_REDIS_ADDR")
	}

	if redisAddr == "" {
		// skip if still not set
		t.Skip("please set -test.registry.storage.cache.redis.addr to test layer info cache against redis")
	}

	pool := &redis.Pool{
		Dial: func() (redis.Conn, error) {
			return redis.Dial("tcp", redisAddr)
		},
		MaxIdle:   1,
		MaxActive: 2,
		TestOnBorrow: func(c redis.Conn, t time.Time) error {
			_, err := c.Do("PING")
			return err
		},
		Wait: false, // if a connection is not available, proceed without cache.
	}

	// Clear the database
	conn := pool.Get()
	if _, err := conn.Do("FLUSHDB"); err != nil {
		t.Fatalf("unexpected error flushing redis db: %v", err)
	}
	conn.Close()

	return pool
}

// TestRedisLayerInfoCache exercises a live redis instance using the cache
// implementation.
func TestRedisBlobDescriptorCacheProvider(t *testing.T) {
	pool := liveRedisPool(t)

	cachecheck.CheckBlobDescriptorCache(t, NewRedisBlobDescriptorCacheProvider(pool))
}

func TestRepositoryScopedClearRevokesRepositoryMembership(t *testing.T) {
	t.Run("in-memory", func(t *testing.T) {
		pool := newFakeRedisPool()
		defer pool.Close()

		checkRepositoryScopedClearRevokesRepositoryMembership(t, pool)
	})

	t.Run("live", func(t *testing.T) {
		pool := liveRedisPool(t)
		defer pool.Close()

		checkRepositoryScopedClearRevokesRepositoryMembership(t, pool)
	})
}

func checkRepositoryScopedClearRevokesRepositoryMembership(t *testing.T, pool *redis.Pool) {
	ctx := context.Background()

	cache := &redisBlobDescriptorService{pool: pool}
	repoA := &repositoryScopedRedisBlobDescriptorService{repo: "foo/repo-a", upstream: cache}
	repoB := &repositoryScopedRedisBlobDescriptorService{repo: "foo/repo-b", upstream: cache}

	dgst := digest.FromString("stale-membership-regression")
	desc := distribution.Descriptor{
		Digest:    dgst,
		Size:      1337,
		MediaType: "application/vnd.oci.image.layer.v1.tar",
	}

	if err := repoA.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error setting descriptor for repo a: %v", err)
	}
	if err := repoB.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error setting descriptor for repo b: %v", err)
	}

	if _, err := repoA.Stat(ctx, dgst); err != nil {
		t.Fatalf("unexpected error statting descriptor for repo a before delete: %v", err)
	}

	if err := repoA.Clear(ctx, dgst); err != nil {
		t.Fatalf("unexpected error clearing descriptor for repo a: %v", err)
	}

	if _, err := repoA.Stat(ctx, dgst); err != distribution.ErrBlobUnknown {
		t.Fatalf("expected repo a stat after clear to return ErrBlobUnknown, got: %v", err)
	}

	// Simulate a peer repository repopulating the shared descriptor after a backend miss.
	if err := repoB.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error warming descriptor for repo b: %v", err)
	}

	if _, err := repoB.Stat(ctx, dgst); err != nil {
		t.Fatalf("unexpected error statting descriptor for repo b after warm: %v", err)
	}
	if _, err := repoA.Stat(ctx, dgst); err != distribution.ErrBlobUnknown {
		t.Fatalf("expected repo a stat after peer warm to return ErrBlobUnknown, got: %v", err)
	}

	conn := pool.Get()
	defer conn.Close()

	member, err := redis.Bool(conn.Do("SISMEMBER", repoA.repositoryBlobSetKey(repoA.repo), dgst))
	if err != nil {
		t.Fatalf("unexpected error checking repo a membership: %v", err)
	}
	if member {
		t.Fatal("expected repo a membership to be removed during clear")
	}

	exists, err := redis.Int(conn.Do("EXISTS", repoA.blobDescriptorHashKey(dgst)))
	if err != nil {
		t.Fatalf("unexpected error checking repo a descriptor hash: %v", err)
	}
	if exists != 0 {
		t.Fatal("expected repo a descriptor hash to be removed during clear")
	}
}

// newFakeRedisPool returns a pool whose connections share a minimal in-memory
// redis store. It supports the set, hash and transaction commands used by the
// cache, so the cache can be tested without a running redis instance.
func newFakeRedisPool() *redis.Pool {
	store := &fakeRedisStore{
		sets:   make(map[string]map[string]struct{}),
		hashes: make(map[string]map[string]string),
	}

	return &redis.Pool{
		Dial: func() (redis.Conn, error) {
			return &fakeRedisConn{store: store}, nil
		},
	}
}

type fakeRedisCommand struct {
	name string
	args []string
}

// fakeRedisConn implements redis.Conn on top of a fakeRedisStore. Replies use
// the same types as a real connection: int64 for integers, []byte for bulk
// strings, nil for missing values and redis.Error for errors.
type fakeRedisConn struct {
	store   *fakeRedisStore
	pending []interface{}
	multi   bool
	queued  []fakeRedisCommand
}

func (c *fakeRedisConn) Close() error { return nil }

func (c *fakeRedisConn) Err() error { return nil }

func (c *fakeRedisConn) Send(name string, args ...interface{}) error {
	c.pending = append(c.pending, c.process(name, args))
	return nil
}

func (c *fakeRedisConn) Flush() error { return nil }

func (c *fakeRedisConn) Receive() (interface{}, error) {
	if len(c.pending) == 0 {
		return nil, fmt.Errorf("fake redis: no pending replies")
	}

	reply := c.pending[0]
	c.pending = c.pending[1:]
	if err, ok := reply.(redis.Error); ok {
		return nil, err
	}

	return reply, nil
}

func (c *fakeRedisConn) Do(name string, args ...interface{}) (interface{}, error) {
	pending := c.pending
	c.pending = nil

	if name == "" {
		if len(pending) == 0 {
			return nil, nil
		}
		return pending, nil
	}

	reply := c.process(name, args)

	var err error
	for _, r := range append(pending, reply) {
		if e, ok := r.(redis.Error); ok && err == nil {
			err = e
		}
	}

	return reply, err
}

func (c *fakeRedisConn) process(name string, args []interface{}) interface{} {
	cmd := fakeRedisCommand{name: strings.ToUpper(name), args: make([]string, len(args))}
	for i, arg := range args {
		switch arg := arg.(type) {
		case []byte:
			cmd.args[i] = string(arg)
		default:
			cmd.args[i] = fmt.Sprint(arg)
		}
	}

	switch cmd.name {
	case "MULTI":
		if c.multi {
			return redis.Error("ERR MULTI calls can not be nested")
		}
		c.multi = true
		return "OK"
	case "EXEC":
		if !c.multi {
			return redis.Error("ERR EXEC without MULTI")
		}
		queued := c.queued
		c.multi, c.queued = false, nil
		return c.store.exec(queued)
	case "DISCARD":
		if !c.multi {
			return redis.Error("ERR DISCARD without MULTI")
		}
		c.multi, c.queued = false, nil
		return "OK"
	}

	if c.multi {
		c.queued = append(c.queued, cmd)
		return "QUEUED"
	}

	return c.store.exec([]fakeRedisCommand{cmd})[0]
}

type fakeRedisStore struct {
	mu     sync.Mutex
	sets   map[string]map[string]struct{}
	hashes map[string]map[string]string
}

// exec applies the commands atomically and returns their replies.
func (s *fakeRedisStore) exec(cmds []fakeRedisCommand) []interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	replies := make([]interface{}, len(cmds))
	for i, cmd := range cmds {
		replies[i] = s.apply(cmd)
	}

	return replies
}

func (s *fakeRedisStore) apply(cmd fakeRedisCommand) interface{} {
	args := cmd.args
	switch cmd.name {
	case "PING":
		return "PONG"
	case "FLUSHDB":
		s.sets = make(map[string]map[string]struct{})
		s.hashes = make(map[string]map[string]string)
		return "OK"
	}

	if len(args) < 1 {
		return redis.Error("ERR wrong number of arguments for '" + strings.ToLower(cmd.name) + "' command")
	}
	key := args[0]

	switch cmd.name {
	case "SADD":
		set, ok := s.sets[key]
		if !ok {
			set = make(map[string]struct{})
			s.sets[key] = set
		}
		var added int64
		for _, member := range args[1:] {
			if _, ok := set[member]; !ok {
				set[member] = struct{}{}
				added++
			}
		}
		return added
	case "SREM":
		set := s.sets[key]
		var removed int64
		for _, member := range args[1:] {
			if _, ok := set[member]; ok {
				delete(set, member)
				removed++
			}
		}
		if set != nil && len(set) == 0 {
			delete(s.sets, key)
		}
		return removed
	case "SISMEMBER":
		if len(args) != 2 {
			return redis.Error("ERR wrong number of arguments for 'sismember' command")
		}
		if _, ok := s.sets[key][args[1]]; ok {
			return int64(1)
		}
		return int64(0)
	case "HSET", "HMSET", "HSETNX":
		if len(args) < 3 || len(args)%2 != 1 {
			return redis.Error("ERR wrong number of arguments for '" + strings.ToLower(cmd.name) + "' command")
		}
		hash, ok := s.hashes[key]
		if !ok {
			hash = make(map[string]string)
			s.hashes[key] = hash
		}
		var added int64
		for i := 1; i < len(args); i += 2 {
			if _, ok := hash[args[i]]; ok {
				if cmd.name == "HSETNX" {
					continue
				}
			} else {
				added++
			}
			hash[args[i]] = args[i+1]
		}
		if cmd.name == "HMSET" {
			return "OK"
		}
		return added
	case "HGET":
		if len(args) != 2 {
			return redis.Error("ERR wrong number of arguments for 'hget' command")
		}
		if value, ok := s.hashes[key][args[1]]; ok {
			return []byte(value)
		}
		return nil
	case "HMGET":
		values := make([]interface{}, len(args)-1)
		for i, field := range args[1:] {
			if value, ok := s.hashes[key][field]; ok {
				values[i] = []byte(value)
			}
		}
		return values
	case "HDEL":
		hash := s.hashes[key]
		var removed int64
		for _, field := range args[1:] {
			if _, ok := hash[field]; ok {
				delete(hash, field)
				removed++
			}
		}
		if hash != nil && len(hash) == 0 {
			delete(s.hashes, key)
		}
		return removed
	case "DEL", "EXISTS":
		var count int64
		for _, k := range args {
			_, isSet := s.sets[k]
			_, isHash := s.hashes[k]
			if isSet || isHash {
				count++
			}
			if cmd.name == "DEL" {
				delete(s.sets, k)
				delete(s.hashes, k)
			}
		}
		return count
	}

	return redis.Error("ERR unknown command '" + strings.ToLower(cmd.name) + "'")
}
