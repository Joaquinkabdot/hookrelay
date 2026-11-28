package signature_test

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/Joaquinkabdot/hookrelay/pkg/signature"
)

// A subscriber verifies the raw body before trusting it.
func ExampleVerify() {
	secret := []byte("whsec_example")
	body := []byte(`{"id":"evt_1","type":"invoice.paid","data":{"amount":4200}}`)

	// hookrelay sends this header with every delivery.
	header := signature.Sign(secret, time.Now(), body)

	if err := signature.Verify(body, header, secret, signature.DefaultTolerance); err != nil {
		fmt.Println("rejected:", err)
		return
	}
	fmt.Println("verified")

	// A tampered body fails verification.
	err := signature.Verify([]byte(`{"id":"evt_1","data":{"amount":1}}`), header, secret, 0)
	fmt.Println(err)
	// Output:
	// verified
	// signature: no signature matches
}

// Verifier supports secret rotation and an HTTP helper.
func ExampleVerifier_VerifyRequest() {
	v := signature.Verifier{
		// Accept both the new and the previous secret during rotation.
		Secrets: [][]byte{
			[]byte(os.Getenv("WEBHOOK_SECRET")),
			[]byte(os.Getenv("WEBHOOK_SECRET_PREVIOUS")),
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
		body, err := v.VerifyRequest(r, 1<<20)
		if err != nil {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		log.Printf("event %s: %s", r.Header.Get("Hookrelay-Event-Id"), body)
		w.WriteHeader(http.StatusNoContent)
	})
	_ = http.ListenAndServe(":9000", mux)
}
