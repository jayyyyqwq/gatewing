// Package ratelimit is a token-bucket rate limiter with one bucket per key
// (a client address, say) and a hard bound on how many buckets it remembers.
//
// A bucket holds up to Burst tokens and gains Rate tokens a second. A request
// takes one token or is refused, along with how long to wait. A full bucket
// carries no information, so forgetting one is free; when the table is full the
// bucket used longest ago is dropped.
package ratelimit

import (
	"container/list"
	"errors"
	"hash/fnv"
	"sync"
	"time"
)

// Config tunes a Limiter.
type Config struct {
	Rate    float64 // tokens added per second per key; must be > 0
	Burst   int     // bucket size; must be >= 1
	MaxKeys int     // most buckets kept across all shards; 100,000
	Shards  int     // independent locks; 16
	Now     func() time.Time
}

type bucket struct {
	key    string
	tokens float64
	last   time.Time
}

type shard struct {
	mu    sync.Mutex
	items map[string]*list.Element // value is *bucket
	order *list.List               // front = most recently used
	max   int
}

// Limiter is safe for concurrent use.
type Limiter struct {
	cfg    Config
	shards []*shard
}

// New returns a limiter, or an error if the configuration cannot work.
func New(cfg Config) (*Limiter, error) {
	switch {
	case cfg.Rate <= 0:
		return nil, errors.New("ratelimit: Rate must be greater than zero")
	case cfg.Burst < 1:
		return nil, errors.New("ratelimit: Burst must be at least 1")
	case cfg.MaxKeys < 0:
		return nil, errors.New("ratelimit: MaxKeys must not be negative")
	case cfg.Shards < 0 || cfg.Shards > 4096:
		return nil, errors.New("ratelimit: Shards must be between 1 and 4096")
	}
	if cfg.MaxKeys == 0 {
		cfg.MaxKeys = 100_000
	}
	if cfg.Shards == 0 {
		cfg.Shards = 16
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	perShard := max(1, (cfg.MaxKeys+cfg.Shards-1)/cfg.Shards)
	l := &Limiter{cfg: cfg, shards: make([]*shard, cfg.Shards)}
	for i := range l.shards {
		l.shards[i] = &shard{items: map[string]*list.Element{}, order: list.New(), max: perShard}
	}
	return l, nil
}

func (l *Limiter) shardFor(key string) *shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	return l.shards[int(h.Sum32())%len(l.shards)]
}

// Allow takes a token for key. If there is none it returns false and how long
// until there will be.
func (l *Limiter) Allow(key string) (ok bool, retryAfter time.Duration) {
	now := l.cfg.Now()
	s := l.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	var b *bucket
	if el, found := s.items[key]; found {
		s.order.MoveToFront(el)
		b = el.Value.(*bucket)
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = min(float64(l.cfg.Burst), b.tokens+elapsed*l.cfg.Rate)
		}
		b.last = now
	} else {
		if len(s.items) >= s.max {
			oldest := s.order.Back()
			delete(s.items, oldest.Value.(*bucket).key)
			s.order.Remove(oldest)
		}
		b = &bucket{key: key, tokens: float64(l.cfg.Burst), last: now}
		s.items[key] = s.order.PushFront(b)
	}

	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := (1 - b.tokens) / l.cfg.Rate
	return false, time.Duration(wait * float64(time.Second))
}

// Len is how many buckets are held.
func (l *Limiter) Len() int {
	n := 0
	for _, s := range l.shards {
		s.mu.Lock()
		n += len(s.items)
		s.mu.Unlock()
	}
	return n
}
