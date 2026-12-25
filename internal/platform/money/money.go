package money

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ParseMinor parses a decimal JSON number (e.g. 250, 250.5, 250.75) into integer minor units
// (2 decimal places, 100 = 1.00) with zero floating-point drift.
func ParseMinor(num json.Number) (int64, error) {
	return ParseMinorString(strings.TrimSpace(num.String()))
}

// ParseMinorString parses a plain base-10 decimal string with up to 2 fractional digits into minor units.
// Scientific notation, leading +, negative numbers, NaN/Inf, and >2 decimal places are rejected.
func ParseMinorString(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("amount is empty")
	}
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, fmt.Errorf("amount must be non-negative")
	}
	if strings.ContainsAny(s, "eE") {
		return 0, fmt.Errorf("scientific notation is not allowed for amounts")
	}

	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, fmt.Errorf("invalid decimal amount %q", s)
	}
	intPart := parts[0]
	if intPart == "" || !allDigits(intPart) {
		return 0, fmt.Errorf("invalid integer part in amount %q", s)
	}
	fracPart := ""
	if len(parts) == 2 {
		fracPart = parts[1]
		if fracPart == "" || !allDigits(fracPart) {
			return 0, fmt.Errorf("invalid fractional part in amount %q", s)
		}
		if len(fracPart) > 2 {
			return 0, fmt.Errorf("amount %q exceeds supported precision of 2 decimal places", s)
		}
	}

	// Pad fraction to 2 digits.
	for len(fracPart) < 2 {
		fracPart += "0"
	}

	whole, err := strconv.ParseInt(intPart, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("amount integer overflow: %w", err)
	}
	frac, err := strconv.ParseInt(fracPart, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("amount fractional error: %w", err)
	}
	if whole > (math.MaxInt64-frac)/100 {
		return 0, fmt.Errorf("amount minor units overflow")
	}
	return whole*100 + frac, nil
}

// ParseMinorFromRaw parses raw JSON bytes representing a JSON number into minor units.
// Non-numeric tokens (such as quoted strings or booleans) are rejected.
func ParseMinorFromRaw(raw json.RawMessage) (int64, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, fmt.Errorf("amount is required")
	}
	if strings.HasPrefix(trimmed, `"`) {
		return 0, fmt.Errorf("amount must be a JSON number, not a string")
	}
	return ParseMinorString(trimmed)
}

// FormatJSONNumber formats minor units as an exact JSON numeric literal.
// Whole amounts render without decimals (e.g. 25000 -> 250); fractional amounts render cleanly
// without trailing zero where unambiguous (e.g. 25050 -> 250.5, 25075 -> 250.75).
func FormatJSONNumber(minor int64) json.Number {
	neg := minor < 0
	if neg {
		minor = -minor
	}
	whole := minor / 100
	frac := minor % 100
	prefix := ""
	if neg {
		prefix = "-"
	}
	if frac == 0 {
		return json.Number(fmt.Sprintf("%s%d", prefix, whole))
	}
	fracStr := fmt.Sprintf("%02d", frac)
	fracStr = strings.TrimRight(fracStr, "0")
	return json.Number(fmt.Sprintf("%s%d.%s", prefix, whole, fracStr))
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
