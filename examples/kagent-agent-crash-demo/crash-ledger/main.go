// Copyright 2026 checkpointd authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command crash-ledger remembers which turns chat-agent has already crashed on, because a crashed actor is rewound and cannot remember it itself.
// It also forwards every other request to the llama.cpp completion server.
// kagent only lets an agent reach the origins its ModelConfig names, so one origin has to serve both.
package main

import (
	"flag"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
)

var (
	addr     = flag.String("addr", "0.0.0.0:8080", "address to listen on")
	upstream = flag.String("upstream", "", "base URL of the llama.cpp completion server that every other request is forwarded to")
)

func main() {
	flag.Parse()
	var target *url.URL
	if *upstream != "" {
		u, err := url.Parse(*upstream)
		if err != nil {
			log.Fatalf("invalid --upstream %q: %v", *upstream, err)
		}
		target = u
	}
	log.Printf("crash-ledger listening on %s (forwarding to %q)", *addr, *upstream)
	log.Fatal(http.ListenAndServe(*addr, newHandler(target)))
}

// newHandler serves POST /crash?turn=ID, which answers 200 the first time it sees ID and 409 every time after, and GET /health.
// When upstream is set, every other request is forwarded to it.
func newHandler(upstream *url.URL) http.Handler {
	var mu sync.Mutex
	seen := map[string]bool{}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /crash", func(w http.ResponseWriter, r *http.Request) {
		turn := r.URL.Query().Get("turn")
		if turn == "" {
			http.Error(w, "missing turn", http.StatusBadRequest)
			return
		}
		mu.Lock()
		already := seen[turn]
		seen[turn] = true
		mu.Unlock()
		if already {
			http.Error(w, "already crashed on this turn", http.StatusConflict)
			return
		}
		log.Printf("turn %s: first crash granted", turn)
		w.WriteHeader(http.StatusOK)
	})
	if upstream != nil {
		mux.Handle("/", httputil.NewSingleHostReverseProxy(upstream))
	}
	return mux
}
