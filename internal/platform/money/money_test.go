package money

import (
	"encoding/json"
	"testing"
)

func TestParseMinorAndFormat(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		fmt  string
	}{
		{"250", 25000, "250"},
		{"250.5", 25050, "250.5"},
		{"250.50", 25050, "250.5"},
		{"0.99", 99, "0.99"},
		{"12345.01", 1234501, "12345.01"},
		{"0", 0, "0"},
	}
	for _, tc := range cases {
		got, err := ParseMinorString(tc.in)
		if err != nil {
			t.Fatalf("ParseMinorString(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseMinorString(%q) = %d, want %d", tc.in, got, tc.want)
		}
		if f := string(FormatJSONNumber(got)); f != tc.fmt {
			t.Fatalf("FormatJSONNumber(%d) = %q, want %q", got, f, tc.fmt)
		}
	}

	invalid := []string{"", "-10", "+10", "1e2", "10.123", "10.", ".5", "abc", `"250"`, "null"}
	for _, bad := range invalid {
		if _, err := ParseMinorFromRaw(json.RawMessage(bad)); err == nil {
			t.Fatalf("ParseMinorFromRaw(%q) expected error, got nil", bad)
		}
	}
}
