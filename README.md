# RateLimiter

A rate limiter and reverse-proxy written in Go. It can run as a standalone gateway in front of any HTTP backend and limit request rates per client IP.

*This is a learning project based on the [Coding Challenges](https://codingchallenges.fyi/challenges/challenge-rate-limiter/) rate limiter challenge.*

## Features

- Token-bucket, fixed-window, sliding-window, and fixed sliding-window rate limiting algorithms.
- Reverse-proxy using `httputil.ReverseProxy`.
- Thread-safe buckets using `sync.Mutex` and a central client map.
- Logs rejected clients (prints IP and source port when returning 429).

## How to Run

1. Start (or leave running) your backend service. Example (runs a simple example backend on port 8080):
```bash
cd multiServer
go run main.go --num 3 --port 8081
```

2. Start the load balancer (with bucket limiter):
```bash
cd ../loadBalancerRateLimiter
go run main.go --rl bucket
```

3. Send requests through the load balancer:
```bash
curl http://localhost:8080/
```

To disable rate limiting in the load balancer:
```bash
go run main.go --rl none
```

To run the standalone rate-limiter proxy forwarding to a single upstream:
```bash
cd ../rateLimiter
go run main.go -listen :9090 -upstream http://localhost:8081 -alg bucket
```

**Example quick test**
From the same client, run:
```bash
for i in {1..15}; do curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8080/; done
```
You should see successful responses until the token bucket is exhausted, then `429` while tokens refill.

**Configuration / tuning**
- `Capacity` and `RefillRate` are defined in the rate limiter code; change them to tune burst capacity and refill speed.
- Consider exposing these values as CLI flags if you want runtime tuning.

---