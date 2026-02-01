package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
)

// usage: go run main.go 8081
func main() {
	port := os.Args[1] // Take port from command line argument

	http.HandleFunc("/unlimited", func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("Unlimited! Let's Go!\n")
	})

	http.HandleFunc("/limited", func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("Limited, don't over use me!\n")
	})

	log.Printf("Starting backend server on port %s...", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
