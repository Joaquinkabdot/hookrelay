package webhook

import "testing"

func TestMatchEventType(t *testing.T) {
	tests := []struct {
		pattern, eventType string
		want               bool
	}{
		{"*", "invoice.paid", true},
		{"*", "x", true},
		{"invoice.paid", "invoice.paid", true},
		{"invoice.paid", "invoice.failed", false},
		{"invoice.paid", "invoice.paid.late", false},
		{"invoice.*", "invoice.paid", true},
		{"invoice.*", "invoice.line.added", true},
		{"invoice.*", "invoice", false},
		{"invoice.*", "invoices.paid", false},
		{"invoice.*", "user.created", false},
		{"invoice*", "invoice.paid", false}, // only ".*" suffixes are wildcards
		{"", "invoice.paid", false},
	}
	for _, tt := range tests {
		t.Run(tt.pattern+"~"+tt.eventType, func(t *testing.T) {
			if got := MatchEventType(tt.pattern, tt.eventType); got != tt.want {
				t.Errorf("MatchEventType(%q, %q) = %v, want %v", tt.pattern, tt.eventType, got, tt.want)
			}
		})
	}
}

func TestEndpointAccepts(t *testing.T) {
	tests := []struct {
		name     string
		patterns []string
		event    string
		want     bool
	}{
		{"no filter accepts all", nil, "user.created", true},
		{"one of many matches", []string{"invoice.*", "user.created"}, "user.created", true},
		{"none match", []string{"invoice.*", "user.deleted"}, "user.created", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ep := Endpoint{EventTypes: tt.patterns}
			if got := ep.Accepts(tt.event); got != tt.want {
				t.Errorf("Accepts(%q) = %v, want %v", tt.event, got, tt.want)
			}
		})
	}
}

func TestValidEventTypeAndPattern(t *testing.T) {
	tests := []struct {
		in                 string
		validType, validPt bool
	}{
		{"invoice.paid", true, true},
		{"user_created", true, true},
		{"a-b.C9", true, true},
		{"*", false, true},
		{"invoice.*", false, true},
		{"", false, false},
		{"invoice.", false, false},
		{".invoice", false, false},
		{"invoice..paid", false, false},
		{"invoice paid", false, false},
		{"invoice.*.paid", false, false},
		{"*.paid", false, false},
		{"ünïcode", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			if got := ValidEventType(tt.in); got != tt.validType {
				t.Errorf("ValidEventType(%q) = %v, want %v", tt.in, got, tt.validType)
			}
			if got := ValidPattern(tt.in); got != tt.validPt {
				t.Errorf("ValidPattern(%q) = %v, want %v", tt.in, got, tt.validPt)
			}
		})
	}
}
