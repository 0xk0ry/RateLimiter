package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"
)

const (
	Capacity   = 10.0
	RefillRate = 1.0
	WindowSecs = 1 // fixed-window size in seconds
)

// TokenBucket represents the state for a single user (IP)
type TokenBucket struct {
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex // Mutex to protect this specific bucket
}

// WindowCounter tracks requests in a fixed time window
type WindowCounter struct {
	count       int
	windowStart time.Time
	mu          sync.Mutex
}

// ClientManager holds all the buckets and windows
type ClientManager struct {
	clients        map[string]*TokenBucket
	windows        map[string]*WindowCounter
	sliding        map[string]*SlidingLog
	slidingWindows map[string]*SlidingWindow
	mu             sync.RWMutex // Mutex to protect the maps
}

// Global manager instance
var manager = ClientManager{
	clients:        make(map[string]*TokenBucket),
	windows:        make(map[string]*WindowCounter),
	sliding:        make(map[string]*SlidingLog),
	slidingWindows: make(map[string]*SlidingWindow),
}

// SlidingWindow holds current and previous window counts for an IP
type SlidingWindow struct {
	currentCount int
	prevCount    int
	windowStart  time.Time
	mu           sync.Mutex
}

// SlidingWindowCounter implements the sliding-window counter algorithm.
// It keeps counts for the current and previous fixed windows and computes
// a weighted sum based on how far we are into the current window.
func (cm *ClientManager) SlidingWindowCounter(ip string) bool {
	cm.mu.Lock()
	sw, exists := cm.slidingWindows[ip]
	if !exists {
		sw = &SlidingWindow{
			currentCount: 0,
			prevCount:    0,
			windowStart:  time.Now(),
		}
		cm.slidingWindows[ip] = sw
	}
	cm.mu.Unlock()

	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	windowSize := float64(WindowSecs)
	elapsed := now.Sub(sw.windowStart).Seconds()

	if elapsed >= windowSize {
		// Determine how many windows have passed since windowStart
		windowsPassed := int(elapsed / windowSize)
		if windowsPassed >= 2 {
			// too much time passed: reset counts
			sw.prevCount = 0
			sw.currentCount = 0
		} else {
			// shift current into previous
			sw.prevCount = sw.currentCount
			sw.currentCount = 0
		}
		// start a fresh current window at 'now'
		sw.windowStart = now
		elapsed = 0
	}

	fraction := elapsed / windowSize // fraction of current window elapsed
	if fraction < 0 {
		fraction = 0
	}
	if fraction > 1 {
		fraction = 1
	}

	weightPrev := 1 - fraction
	weighted := float64(sw.currentCount) + weightPrev*float64(sw.prevCount)

	if weighted < Capacity {
		sw.currentCount++
		return true
	}
	return false
}

// SlidingLog keeps a timestamped log of recent requests for an IP
type SlidingLog struct {
	timestamps []time.Time
	mu         sync.Mutex
}

// SlidingLog algorithm: keep timestamps within a sliding window and
// allow the request if the number of timestamps in the window is < Capacity
func (cm *ClientManager) SlidingLog(ip string) bool {
	// get or create log
	cm.mu.Lock()
	sl, exists := cm.sliding[ip]
	if !exists {
		sl = &SlidingLog{
			timestamps: make([]time.Time, 0, int(Capacity)),
		}
		cm.sliding[ip] = sl
	}
	cm.mu.Unlock()

	sl.mu.Lock()
	defer sl.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-time.Duration(WindowSecs) * time.Second)

	// Evict old timestamps (timestamps are kept in chronological order)
	i := 0
	for i < len(sl.timestamps) && sl.timestamps[i].Before(cutoff) {
		i++
	}
	if i > 0 {
		// slice to keep only recent timestamps
		sl.timestamps = append([]time.Time(nil), sl.timestamps[i:]...)
	}

	if len(sl.timestamps) < int(Capacity) {
		// allow and record
		sl.timestamps = append(sl.timestamps, now)
		return true
	}

	// would exceed capacity
	return false
}

// Bucket is the previous token-bucket implementation (renamed from Allow)
func (cm *ClientManager) Bucket(ip string) bool {
	// Get or Create the Bucket
	cm.mu.Lock()
	bucket, exists := cm.clients[ip]
	if !exists {
		bucket = &TokenBucket{
			tokens:     Capacity,
			lastRefill: time.Now(),
		}
		cm.clients[ip] = bucket
	}
	cm.mu.Unlock()

	bucket.mu.Lock()
	defer bucket.mu.Unlock()

	now := time.Now()

	elapsed := now.Sub(bucket.lastRefill).Seconds()
	bucket.tokens = bucket.tokens + (elapsed * RefillRate)
	if bucket.tokens > Capacity {
		bucket.tokens = Capacity
	}

	// Update timestamp
	bucket.lastRefill = now

	// Check if we have enough tokens
	if bucket.tokens >= 1.0 {
		bucket.tokens -= 1.0
		return true
	}

	return false
}

// FixedWindow implements a simple fixed-window counter per IP
func (cm *ClientManager) FixedWindow(ip string) bool {
	cm.mu.Lock()
	wc, exists := cm.windows[ip]
	if !exists {
		wc = &WindowCounter{
			count:       1,
			windowStart: time.Now(),
		}
		cm.windows[ip] = wc
		cm.mu.Unlock()
		return true
	}
	cm.mu.Unlock()

	wc.mu.Lock()
	defer wc.mu.Unlock()

	now := time.Now()
	if now.Sub(wc.windowStart) >= time.Duration(WindowSecs)*time.Second {
		// New window
		wc.windowStart = now
		wc.count = 1
		return true
	}

	if wc.count < int(Capacity) {
		wc.count++
		return true
	}

	return false
}

// Allow dispatches to the chosen algorithm: "bucket", "fixedWindow", or "slidingLog"
func (cm *ClientManager) Allow(ip string, alg string) bool {
	switch alg {
	case "fixedWindow":
		return cm.FixedWindow(ip)
	case "slidingLog":
		return cm.SlidingLog(ip)
	case "slidingWindow":
		return cm.SlidingWindowCounter(ip)
	default:
		return cm.Bucket(ip)
	}
}

// rateLimiter middleware; caller should pass the desired algorithm name
func rateLimiter(next http.HandlerFunc, alg string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Stripping port for VUs as each VU has their own port
		host, port, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
			port = ""
		}

		if manager.Allow(host, alg) {
			next(w, r)
		} else {
			fmt.Printf("429 Too Many Requests - oversending from %s:%s\n", host, port)
			http.Error(w, "429 Too Many Requests", http.StatusTooManyRequests)
		}
	}
}

// 5. SERVER SETUP

func main() {
	// CLI flags: listen address for this proxy, upstream backend URL, and algorithm
	listen := flag.String("listen", ":9090", "listen address for rate-limiter proxy")
	upstream := flag.String("upstream", "http://localhost:8080", "upstream backend URL")
	alg := flag.String("alg", "bucket", "algorithm to use: bucket|fixedWindow|slidingLog|slidingWindow")
	flag.Parse()

	target, err := url.Parse(*upstream)
	if err != nil {
		log.Fatalf("invalid upstream URL %q: %v", *upstream, err)
	}

	proxy := httputil.NewSingleHostReverseProxy(target)

	// Single handler: apply rate limit by client IP, then proxy
	http.HandleFunc("/limited", func(w http.ResponseWriter, r *http.Request) {
		host, port, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
			port = ""
		}

		if manager.Allow(host, *alg) {
			proxy.ServeHTTP(w, r)
			return
		}

		fmt.Printf("429 Too Many Requests - oversending from %s:%s\n", host, port)
		http.Error(w, "429 Too Many Requests", http.StatusTooManyRequests)
	})

	log.Printf("Rate-limiter proxy listening on %s, forwarding to %s (alg=%s)", *listen, target.String(), *alg)
	log.Fatal(http.ListenAndServe(*listen, nil))
}
