package phone

import "testing"

func TestNormalize(t *testing.T) {
	for _, s := range []string{" +1 (202) 555-0100 ", "12025550100", "+1 2025550100"} {
		if got, err := Normalize(s); err != nil || got != "+12025550100" {
			t.Fatal("failed to normalize")
		}
	}
	for _, s := range []string{"", "001234567", "+0000000", "+123456", "+1234567890123456", "12+345678", "++12345678", "+1234567x", "1234\n5678"} {
		if _, err := Normalize(s); err == nil {
			t.Fatal("invalid number accepted")
		}
	}
}
