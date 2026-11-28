package signature

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var (
	testSecret = []byte("whsec_test")
	testTime   = time.Unix(1732780800, 0)
)

// TestComputeKnownVector pins the scheme so a refactor cannot silently change
// the wire format. The expected value was produced independently with:
//
//	printf '1732780800.{"id":"evt_1"}' | openssl dgst -sha256 -hmac whsec_test
func TestComputeKnownVector(t *testing.T) {
	got := hex.EncodeToString(Compute(testSecret, 1732780800, []byte(`{"id":"evt_1"}`)))
	const want = "c981719103d17ccb82ce8adf68fc7876b3d1acabefd348fce8b018ce55392747"
	if got != want {
		t.Fatalf("Compute = %s, want %s", got, want)
	}
}

func TestSignFormat(t *testing.T) {
	h := Sign(testSecret, testTime, []byte("{}"))
	if !strings.HasPrefix(h, "t=1732780800,v1=") || len(h) != len("t=1732780800,v1=")+64 {
		t.Fatalf("unexpected header %q", h)
	}
}

func TestParseHeader(t *testing.T) {
	sig := strings.Repeat("ab", 32)
	tests := []struct {
		name    string
		in      string
		wantTS  int64
		wantN   int
		wantErr error
	}{
		{"single", "t=10,v1=" + sig, 10, 1, nil},
		{"rotation", "t=10,v1=" + sig + ",v1=" + sig, 10, 2, nil},
		{"spaces and order", " v1=" + sig + " , t=10 ", 10, 1, nil},
		{"unknown keys ignored", "t=10,v0=zz,v1=" + sig, 10, 1, nil},
		{"empty", "", 0, 0, ErrMalformedHeader},
		{"no timestamp", "v1=" + sig, 0, 0, ErrMalformedHeader},
		{"duplicate timestamp", "t=1,t=2,v1=" + sig, 0, 0, ErrMalformedHeader},
		{"negative timestamp", "t=-1,v1=" + sig, 0, 0, ErrMalformedHeader},
		{"non-numeric timestamp", "t=abc,v1=" + sig, 0, 0, ErrMalformedHeader},
		{"no signature", "t=10", 0, 0, ErrNoSignature},
		{"short signature", "t=10,v1=abcd", 0, 0, ErrMalformedHeader},
		{"non-hex signature", "t=10,v1=" + strings.Repeat("zz", 32), 0, 0, ErrMalformedHeader},
		{"missing equals", "t=10,v1", 0, 0, ErrMalformedHeader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, err := ParseHeader(tt.in)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if h.Timestamp != tt.wantTS || len(h.Signatures) != tt.wantN {
				t.Fatalf("got ts=%d n=%d, want ts=%d n=%d", h.Timestamp, len(h.Signatures), tt.wantTS, tt.wantN)
			}
		})
	}
}

func TestVerify(t *testing.T) {
	payload := []byte(`{"id":"evt_1","type":"invoice.paid"}`)
	valid := Sign(testSecret, testTime, payload)
	fixedNow := func(d time.Duration) func() time.Time {
		return func() time.Time { return testTime.Add(d) }
	}
	tests := []struct {
		name    string
		v       Verifier
		payload []byte
		header  string
		wantErr error
	}{
		{"valid", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(0)}, payload, valid, nil},
		{"valid within tolerance", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(4 * time.Minute)}, payload, valid, nil},
		{"rotated secret", Verifier{Secrets: [][]byte{[]byte("new"), testSecret}, Now: fixedNow(0)}, payload, valid, nil},
		{"wrong secret", Verifier{Secrets: [][]byte{[]byte("other")}, Now: fixedNow(0)}, payload, valid, ErrMismatch},
		{"tampered payload", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(0)}, []byte(`{"id":"evt_2"}`), valid, ErrMismatch},
		{"replayed too late", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(6 * time.Minute)}, payload, valid, ErrExpired},
		{"from the future", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(-6 * time.Minute)}, payload, valid, ErrExpired},
		{"custom tolerance", Verifier{Secrets: [][]byte{testSecret}, Tolerance: time.Minute, Now: fixedNow(2 * time.Minute)}, payload, valid, ErrExpired},
		{"tolerance disabled", Verifier{Secrets: [][]byte{testSecret}, Tolerance: -1, Now: fixedNow(240 * time.Hour)}, payload, valid, nil},
		{"timestamp swapped", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(0)}, payload, strings.Replace(valid, "t=1732780800", "t=1732780801", 1), ErrMismatch},
		{"missing header", Verifier{Secrets: [][]byte{testSecret}, Now: fixedNow(0)}, payload, "", ErrMalformedHeader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.v.Verify(tt.payload, tt.header); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Verify err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestVerifyFunc(t *testing.T) {
	payload := []byte("hello")
	if err := Verify(payload, Sign(testSecret, time.Now(), payload), testSecret, 0); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestVerifyRequest(t *testing.T) {
	payload := []byte(`{"ok":true}`)
	v := Verifier{Secrets: [][]byte{testSecret}, Now: func() time.Time { return testTime }}

	r := httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(payload))
	r.Header.Set(HeaderName, Sign(testSecret, testTime, payload))
	body, err := v.VerifyRequest(r, 1024)
	if err != nil || !bytes.Equal(body, payload) {
		t.Fatalf("VerifyRequest = %q, %v", body, err)
	}

	r = httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(payload))
	r.Header.Set(HeaderName, Sign(testSecret, testTime, payload))
	if _, err := v.VerifyRequest(r, 4); err == nil {
		t.Fatal("expected error for oversized body")
	}
}

func FuzzParseHeader(f *testing.F) {
	f.Add("t=1732780800,v1=" + strings.Repeat("ab", 32))
	f.Add("t=1,v1=" + strings.Repeat("00", 32) + ",v1=" + strings.Repeat("ff", 32))
	f.Add("v1=,t=")
	f.Add(",,,")
	f.Fuzz(func(t *testing.T, in string) {
		h, err := ParseHeader(in)
		if err != nil {
			return
		}
		// Anything accepted must round-trip through the canonical encoding.
		var b strings.Builder
		fmt.Fprintf(&b, "t=%d", h.Timestamp)
		for _, s := range h.Signatures {
			fmt.Fprintf(&b, ",v1=%x", s)
		}
		h2, err := ParseHeader(b.String())
		if err != nil {
			t.Fatalf("re-parse of %q failed: %v", b.String(), err)
		}
		if h2.Timestamp != h.Timestamp || len(h2.Signatures) != len(h.Signatures) {
			t.Fatalf("round trip mismatch: %+v vs %+v", h, h2)
		}
	})
}

func FuzzSignVerify(f *testing.F) {
	f.Add([]byte("secret"), []byte(`{"a":1}`), int64(1732780800))
	f.Fuzz(func(t *testing.T, secret, payload []byte, ts int64) {
		if ts <= 0 || ts > 1<<40 {
			return
		}
		signedAt := time.Unix(ts, 0)
		v := Verifier{Secrets: [][]byte{secret}, Now: func() time.Time { return signedAt }}
		if err := v.Verify(payload, Sign(secret, signedAt, payload)); err != nil {
			t.Fatalf("own signature rejected: %v", err)
		}
	})
}

func BenchmarkSign(b *testing.B) {
	for _, size := range []int{256, 4 << 10, 64 << 10} {
		payload := bytes.Repeat([]byte("x"), size)
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				Sign(testSecret, testTime, payload)
			}
		})
	}
}

func BenchmarkVerify(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 4<<10)
	header := Sign(testSecret, testTime, payload)
	v := Verifier{Secrets: [][]byte{testSecret}, Now: func() time.Time { return testTime }}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := v.Verify(payload, header); err != nil {
			b.Fatal(err)
		}
	}
}
