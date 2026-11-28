// Package signature signs and verifies hookrelay webhook requests.
//
// Every delivery carries a Hookrelay-Signature header of the form
//
//	t=1732780800,v1=5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd
//
// t is the Unix time (seconds) at which the request was signed, and each v1 is
// the lowercase hex HMAC-SHA256 of "<t>.<raw request body>" keyed with the
// endpoint secret. Binding the timestamp into the MAC lets receivers reject
// replayed requests: a captured request cannot be re-sent with a fresh
// timestamp without the secret. A header may contain several v1 entries
// (for example while a secret is being rotated); a request is valid if any of
// them matches. Unknown keys are ignored so the scheme can evolve.
//
// Subscribers only need this package (standard library only) to verify
// requests; see the examples.
package signature

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// HeaderName is the HTTP header that carries the signature.
	HeaderName = "Hookrelay-Signature"
	// DefaultTolerance is the recommended maximum age of a signed request.
	DefaultTolerance = 5 * time.Minute
)

// Errors returned by ParseHeader and Verify. Match them with errors.Is.
var (
	ErrMalformedHeader = errors.New("signature: malformed header")
	ErrNoSignature     = errors.New("signature: header has no v1 signature")
	ErrExpired         = errors.New("signature: timestamp outside tolerance")
	ErrMismatch        = errors.New("signature: no signature matches")
)

// Compute returns the raw HMAC-SHA256 of "<timestamp>.<payload>" keyed with
// secret.
func Compute(secret []byte, timestamp int64, payload []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	var buf [20]byte
	mac.Write(strconv.AppendInt(buf[:0], timestamp, 10))
	mac.Write([]byte{'.'})
	mac.Write(payload)
	return mac.Sum(nil)
}

// Sign returns the Hookrelay-Signature header value for payload signed at t.
func Sign(secret []byte, t time.Time, payload []byte) string {
	ts := t.Unix()
	sig := Compute(secret, ts, payload)
	b := make([]byte, 0, 2+20+4+hex.EncodedLen(len(sig)))
	b = append(b, "t="...)
	b = strconv.AppendInt(b, ts, 10)
	b = append(b, ",v1="...)
	b = hex.AppendEncode(b, sig)
	return string(b)
}

// Header is a parsed Hookrelay-Signature header.
type Header struct {
	Timestamp  int64
	Signatures [][]byte // decoded v1 MACs
}

// ParseHeader parses a Hookrelay-Signature header value. It requires exactly
// one positive timestamp and at least one well-formed v1 signature.
func ParseHeader(value string) (Header, error) {
	var h Header
	seenT := false
	for item := range strings.SplitSeq(value, ",") {
		key, val, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok {
			return Header{}, fmt.Errorf("%w: item %q is not key=value", ErrMalformedHeader, item)
		}
		switch key {
		case "t":
			if seenT {
				return Header{}, fmt.Errorf("%w: duplicate timestamp", ErrMalformedHeader)
			}
			ts, err := strconv.ParseInt(val, 10, 64)
			if err != nil || ts <= 0 {
				return Header{}, fmt.Errorf("%w: invalid timestamp %q", ErrMalformedHeader, val)
			}
			h.Timestamp, seenT = ts, true
		case "v1":
			sig, err := hex.DecodeString(val)
			if err != nil || len(sig) != sha256.Size {
				return Header{}, fmt.Errorf("%w: invalid v1 signature", ErrMalformedHeader)
			}
			h.Signatures = append(h.Signatures, sig)
		}
	}
	if !seenT {
		return Header{}, fmt.Errorf("%w: missing timestamp", ErrMalformedHeader)
	}
	if len(h.Signatures) == 0 {
		return Header{}, ErrNoSignature
	}
	return h, nil
}

// Verifier checks signatures against one or more secrets. The zero value is
// not usable: set at least one secret.
type Verifier struct {
	// Secrets are tried in order; listing both the old and the new secret
	// allows zero-downtime rotation.
	Secrets [][]byte
	// Tolerance is the maximum allowed difference between the signed
	// timestamp and now. Zero means DefaultTolerance; negative disables the
	// check (not recommended).
	Tolerance time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// Verify checks that header is a valid signature of payload.
func (v Verifier) Verify(payload []byte, header string) error {
	h, err := ParseHeader(header)
	if err != nil {
		return err
	}
	tolerance := v.Tolerance
	if tolerance == 0 {
		tolerance = DefaultTolerance
	}
	if tolerance > 0 {
		now := time.Now
		if v.Now != nil {
			now = v.Now
		}
		age := now().Sub(time.Unix(h.Timestamp, 0))
		if age > tolerance || age < -tolerance {
			return fmt.Errorf("%w: signed %s ago", ErrExpired, age.Round(time.Second))
		}
	}
	for _, secret := range v.Secrets {
		expected := Compute(secret, h.Timestamp, payload)
		for _, sig := range h.Signatures {
			if hmac.Equal(expected, sig) {
				return nil
			}
		}
	}
	return ErrMismatch
}

// VerifyRequest reads at most maxBytes of r's body and verifies its
// signature. It returns the body so the handler can decode it; the body must
// be verified as raw bytes, before any JSON decoding.
func (v Verifier) VerifyRequest(r *http.Request, maxBytes int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("signature: read body: %w", err)
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("signature: body exceeds %d bytes", maxBytes)
	}
	if err := v.Verify(body, r.Header.Get(HeaderName)); err != nil {
		return nil, err
	}
	return body, nil
}

// Verify checks header against payload with a single secret, using the
// current time and the given tolerance (zero means DefaultTolerance).
func Verify(payload []byte, header string, secret []byte, tolerance time.Duration) error {
	return Verifier{Secrets: [][]byte{secret}, Tolerance: tolerance}.Verify(payload, header)
}
