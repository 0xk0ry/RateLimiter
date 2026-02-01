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
	"sync/atomic"
	"time"
)

// Backend holds the data for a single server
type Backend struct {
	URL               *url.URL
	Alive             bool
	mux               sync.RWMutex
	ReverseProxy      *httputil.ReverseProxy
	ActiveConnections int64
}

// Helper to increment/decrement safely
func (b *Backend) IncreaseConnections() {
	atomic.AddInt64(&b.ActiveConnections, 1)
}

func (b *Backend) DecreaseConnections() {
	atomic.AddInt64(&b.ActiveConnections, -1)
}

func (b *Backend) GetActiveConnections() int64 {
	return atomic.LoadInt64(&b.ActiveConnections)
}

// SetAlive safely updates the status (Thread-Safe)
func (b *Backend) SetAlive(alive bool) {
	b.mux.Lock()
	b.Alive = alive
	b.mux.Unlock()
}

// IsAlive safely reads the status (Thread-Safe)
func (b *Backend) IsAlive() bool {
	b.mux.RLock()
	defer b.mux.RUnlock()
	return b.Alive
}

// ServerPool holds all backends and the counter for Round Robin
type ServerPool struct {
	backends  []*Backend
	current   uint64
	algorithm string
}

// GetNextPeer returns the next active server using configured algorithm
func (s *ServerPool) GetNextPeer() *Backend {
	n := len(s.backends)
	if n == 0 {
		return nil
	}

	// Round-robin selection: try up to n backends starting from NextIndex()
	if s.algorithm == "rr" || s.algorithm == "round" {
		start := s.NextIndex()
		for i := 0; i < n; i++ {
			idx := (start + i) % n
			if s.backends[idx].IsAlive() {
				return s.backends[idx]
			}
		}
		return nil
	}

	// Default: least-connections
	var best *Backend
	var minConnections int64 = -1 // Start with -1 as "infinity" substitute

	for _, b := range s.backends {
		if !b.IsAlive() {
			continue
		}

		// Get current load
		conn := b.GetActiveConnections()

		// If this is the first alive backend we found, OR it has fewer connections than the current best
		if best == nil || conn < minConnections {
			best = b
			minConnections = conn
		}
	}
	return best
}

// NextIndex atomically increases the counter
func (s *ServerPool) NextIndex() int {
	return int(atomic.AddUint64(&s.current, uint64(1)) % uint64(len(s.backends)))
}

// HealthCheck loops through servers and pings them
func (s *ServerPool) HealthCheck() {
	for _, b := range s.backends {
		status := "up"
		alive := isBackendAlive(b.URL)
		b.SetAlive(alive)
		if !alive {
			status = "down"
		}
		log.Printf("%s [%s]", b.URL, status)
	}
}

// isBackendAlive tries to connect via TCP
func isBackendAlive(u *url.URL) bool {
	timeout := 2 * time.Second
	conn, err := net.DialTimeout("tcp", u.Host, timeout)
	if err != nil {
		fmt.Println("Site unreachable, error: ", err)
		return false
	}
	_ = conn.Close()
	return true
}

// --- Multiple per-IP rate limiter strategies ---
const (
	Capacity   = 10.0
	RefillRate = 1.0
	WindowSecs = 1
)

// TokenBucket represents the state for a single client IP
type TokenBucket struct {
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex
}

// WindowCounter tracks requests in a fixed time window
type WindowCounter struct {
	count       int
	windowStart time.Time
	mu          sync.Mutex
}

// SlidingLog keeps a timestamped log of recent requests for an IP
type SlidingLog struct {
	timestamps []time.Time
	mu         sync.Mutex
}

// SlidingWindow holds current and previous window counts for an IP
type SlidingWindow struct {
	currentCount int
	prevCount    int
	windowStart  time.Time
	mu           sync.Mutex
}

// ClientManager holds all the buckets and windows
type ClientManager struct {
	clients        map[string]*TokenBucket
	windows        map[string]*WindowCounter
	sliding        map[string]*SlidingLog
	slidingWindows map[string]*SlidingWindow
	mu             sync.RWMutex
}

var manager = ClientManager{
	clients:        make(map[string]*TokenBucket),
	windows:        make(map[string]*WindowCounter),
	sliding:        make(map[string]*SlidingLog),
	slidingWindows: make(map[string]*SlidingWindow),
}

// Bucket implementation (token-bucket)
func (cm *ClientManager) Bucket(ip string) bool {
	cm.mu.Lock()
	bucket, exists := cm.clients[ip]
	if !exists {
		bucket = &TokenBucket{tokens: Capacity, lastRefill: time.Now()}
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
	bucket.lastRefill = now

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
		wc = &WindowCounter{count: 1, windowStart: time.Now()}
		cm.windows[ip] = wc
		cm.mu.Unlock()
		return true
	}
	cm.mu.Unlock()

	wc.mu.Lock()
	defer wc.mu.Unlock()

	now := time.Now()
	if now.Sub(wc.windowStart) >= time.Duration(WindowSecs)*time.Second {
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

// SlidingLog algorithm
func (cm *ClientManager) SlidingLog(ip string) bool {
	cm.mu.Lock()
	sl, exists := cm.sliding[ip]
	if !exists {
		sl = &SlidingLog{timestamps: make([]time.Time, 0, int(Capacity))}
		cm.sliding[ip] = sl
	}
	cm.mu.Unlock()

	sl.mu.Lock()
	defer sl.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-time.Duration(WindowSecs) * time.Second)

	i := 0
	for i < len(sl.timestamps) && sl.timestamps[i].Before(cutoff) {
		i++
	}
	if i > 0 {
		sl.timestamps = append([]time.Time(nil), sl.timestamps[i:]...)
	}

	if len(sl.timestamps) < int(Capacity) {
		sl.timestamps = append(sl.timestamps, now)
		return true
	}
	return false
}

// SlidingWindowCounter implementation
func (cm *ClientManager) SlidingWindowCounter(ip string) bool {
	cm.mu.Lock()
	sw, exists := cm.slidingWindows[ip]
	if !exists {
		sw = &SlidingWindow{currentCount: 0, prevCount: 0, windowStart: time.Now()}
		cm.slidingWindows[ip] = sw
	}
	cm.mu.Unlock()

	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	windowSize := float64(WindowSecs)
	elapsed := now.Sub(sw.windowStart).Seconds()

	if elapsed >= windowSize {
		windowsPassed := int(elapsed / windowSize)
		if windowsPassed >= 2 {
			sw.prevCount = 0
			sw.currentCount = 0
		} else {
			sw.prevCount = sw.currentCount
			sw.currentCount = 0
		}
		sw.windowStart = now
		elapsed = 0
	}

	fraction := elapsed / windowSize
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

// Allow dispatches to chosen algorithm
func (cm *ClientManager) Allow(ip string, alg string) bool {
	switch alg {
	case "fixedWindow":
		return cm.FixedWindow(ip)
	case "slidingLog":
		return cm.SlidingLog(ip)
	case "slidingWindow":
		return cm.SlidingWindowCounter(ip)
	case "none":
		return true
	default:
		return cm.Bucket(ip)
	}
}

func main() {
	// parse algorithm flags
	lb := flag.String("lb", "least", "load balancing algorithm")
	rl := flag.String("rl", "bucket", "rate limiter algorithm: bucket|fixedWindow|slidingLog|slidingWindow|none")
	flag.Parse()
	// 1. Define our backend servers
	servers := []string{
		"http://localhost:8081",
		"http://localhost:8082",
		"http://localhost:8083",
	}

	serverPool := ServerPool{algorithm: *lb}

	// 2. Initialize the pool
	for _, serverUrl := range servers {
		u, _ := url.Parse(serverUrl)
		proxy := httputil.NewSingleHostReverseProxy(u)

		// Custom Error Handler for the proxy (if server dies mid-request)
		proxy.ErrorHandler = func(writer http.ResponseWriter, request *http.Request, e error) {
			log.Printf("[%s] %s\n", serverUrl, e.Error())
			writer.WriteHeader(http.StatusBadGateway)
			fmt.Fprint(writer, "Server Down")
		}

		serverPool.backends = append(serverPool.backends, &Backend{
			URL:          u,
			Alive:        true,
			ReverseProxy: proxy,
		})
	}

	// 3. Start Health Check in a separate Goroutine
	go func() {
		for {
			serverPool.HealthCheck()
			time.Sleep(10 * time.Second) // Check every 10s
		}
	}()

	// 4. The LB Handler
	server := http.Server{
		Addr: ":8080",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Rate-limit by client IP before selecting backend
			host, port, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				host = r.RemoteAddr
			}

			if !manager.Allow(host, *rl) {
				log.Printf("429 Too Many Requests - %s:%s (rl=%s)", host, port, *rl)
				http.Error(w, "429 Too Many Requests", http.StatusTooManyRequests)
				return
			}

			// 1. Pick the best server (Least Connections)
			peer := serverPool.GetNextPeer()
			if peer != nil {
				// 2. Increment Count (Request Started)
				peer.IncreaseConnections()

				// 3. Decrement Count (Request Finished)
				// defer ensures this runs even if the request crashes or finishes
				defer peer.DecreaseConnections()

				// 4. Forward the request
				peer.ReverseProxy.ServeHTTP(w, r)
				return
			}
			http.Error(w, "Service not available", http.StatusServiceUnavailable)
		}),
	}

	log.Printf("Load Balancer started at %s using alg=%s\n", server.Addr, serverPool.algorithm)
	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
