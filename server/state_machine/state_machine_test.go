package statemachine

import "testing"

func TestApply(t *testing.T) {
	for _, tc := range []struct {
		name, op         string
		exists           bool
		value, expected  string
		success, present bool
		want             string
	}{
		{"add empty value", "ADD", false, "", "", true, true, ""},
		{"duplicate add", "ADD", true, "new", "", false, true, "old"},
		{"overwrite", "put", true, "new", "", true, true, "new"},
		{"missing CAS with empty expected", "CAS", false, "new", "", false, false, ""},
		{"mismatched CAS", "CAS", true, "new", "wrong", false, true, "old"},
		{"matching CAS", "CAS", true, "new", "old", true, true, "new"},
		{"missing delete", "DEL", false, "", "", false, false, ""},
		{"delete", "DEL", true, "", "", true, false, ""},
		{"unknown operation", "OTHER", true, "new", "", false, true, "old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sm := StateMachine{"other": {"k": "untouched"}}
			if tc.exists {
				sm["users"] = map[string]string{"k": "old"}
			}
			if got := sm.Apply(tc.op, "users", "k", tc.value, tc.expected); got != tc.success {
				t.Errorf("success=%t, want %t", got, tc.success)
			}
			if got, ok := sm.Get("users", "k"); got != tc.want || ok != tc.present {
				t.Errorf("got (%q, %t), want (%q, %t)", got, ok, tc.want, tc.present)
			}
			if got, _ := sm.Get("other", "k"); got != "untouched" {
				t.Error("modified a different namespace")
			}
		})
	}
}
