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
)

// TokenBucket represents the state for a single user (IP)
type TokenBucket struct {
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex // Mutex to protect this specific bucket
}

// ClientManager holds all the buckets
type ClientManager struct {
	clients map[string]*TokenBucket
	mu      sync.RWMutex // Mutex to protect the map itself
}

// Global manager instance
var manager = ClientManager{
	clients: make(map[string]*TokenBucket),
}

func (cm *ClientManager) Allow(ip string) bool {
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

func rateLimiter(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		//! Stripping port for VUs as each VUs has their own port
		host, port, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
			port = ""
		}

		if manager.Allow(host) {
			next(w, r)
		} else {
			fmt.Printf("429 Too Many Requests - oversending from %s:%s\n", host, port)
			http.Error(w, "429 Too Many Requests", http.StatusTooManyRequests)
		}
	}
}

// 5. SERVER SETUP

func main() {
	// CLI flags: listen address for this proxy, and upstream backend URL
	listen := flag.String("listen", ":9090", "listen address for rate-limiter proxy")
	upstream := flag.String("upstream", "http://localhost:8080", "upstream backend URL")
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

		if manager.Allow(host) {
			proxy.ServeHTTP(w, r)
			return
		}

		fmt.Printf("429 Too Many Requests - oversending from %s:%s\n", host, port)
		http.Error(w, "429 Too Many Requests", http.StatusTooManyRequests)
	})

	log.Printf("Rate-limiter proxy listening on %s, forwarding to %s", *listen, target.String())
	log.Fatal(http.ListenAndServe(*listen, nil))
}
