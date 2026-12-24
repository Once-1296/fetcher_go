package stage

import (
	"encoding/json"
	"testing"
)

func TestAppendJSONString(t *testing.T) {
	for _, s := range []string{"plain", `q"uote\back`, "ctl\x00\x1f\a\v", "ünïcødé ✓", "bad\xffutf8"} {
		var got string
		if err := json.Unmarshal(AppendJSONString(nil, s), &got); err != nil {
			t.Fatalf("%q: invalid JSON: %v", s, err)
		}
		if s != "bad\xffutf8" && got != s {
			t.Fatalf("round trip %q -> %q", s, got)
		}
	}
}
