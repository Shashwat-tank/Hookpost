// Command receiver is a minimal webhook consumer showing how to verify Hookpost deliveries
// and deduplicate retries. Run it, then register http://<host>:9000/webhooks as an endpoint
// and start it with WEBHOOK_SECRET set to the endpoint's secret.
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Shashwat-tank/hookpost/pkg/signature"
)

func main() {
	secret := os.Getenv("WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("set WEBHOOK_SECRET to the endpoint's whsec_... secret")
	}
	var mu sync.Mutex
	seen := map[string]bool{} // use a database table with a unique key in production

	http.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
		// 1. Verify against the raw body before parsing it.
		if err := signature.Verify(r.Header.Get(signature.Header), secret, body, 5*time.Minute, time.Now()); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var ev struct {
			ID   string          `json:"id"`
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &ev); err != nil {
			http.Error(w, "bad JSON", http.StatusBadRequest)
			return
		}
		// 2. Delivery is at-least-once: skip events already handled.
		mu.Lock()
		dup := seen[ev.ID]
		seen[ev.ID] = true
		mu.Unlock()
		if dup {
			w.WriteHeader(http.StatusOK)
			return
		}
		// 3. Answer fast; do slow work asynchronously.
		log.Printf("event %s %s %s", ev.ID, ev.Type, ev.Data)
		w.WriteHeader(http.StatusOK)
	})
	log.Println("listening on :9000")
	log.Fatal(http.ListenAndServe(":9000", nil))
}
