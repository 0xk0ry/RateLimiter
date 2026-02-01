package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
)

// usage: go run main.go --num 3 --port 8081
func main() {
	num := flag.Int("num", 1, "number of backend servers to start")
	port := flag.Int("port", 8081, "starting port number")
	flag.Parse()

	if *num < 1 {
		log.Fatalf("invalid --num: must be >= 1")
	}

	http.HandleFunc("/unlimited", func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("Unlimited! Let's Go!\n")
		_, _ = w.Write([]byte("Unlimited! Let's Go!\n"))
	})

	http.HandleFunc("/limited", func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("Limited, don't over use me!\n")
		_, _ = w.Write([]byte("Limited, don't over use me!\n"))
	})

	for i := 0; i < *num; i++ {
		p := *port + i
		go func(p int) {
			addr := fmt.Sprintf(":%d", p)
			log.Printf("Starting backend server on port %d...", p)
			if err := http.ListenAndServe(addr, nil); err != nil {
				log.Fatalf("server on port %d exited: %v", p, err)
			}
		}(p)
	}

	// Block forever to keep the process running
	select {}
}
