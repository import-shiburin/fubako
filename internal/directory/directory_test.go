package directory

import (
	"strings"
	"testing"
)

func TestArgon2idParameters(t *testing.T) {
	good := HashPassword("pw")
	if err := checkHashFormat(good); err != nil {
		t.Fatal(err)
	}
	for _, params := range []string{"m=65536,t=0,p=4", "m=65536,t=3,p=0", "m=1048576,t=3,p=4"} {
		h := strings.Replace(good, "m=65536,t=3,p=4", params, 1)
		if err := checkHashFormat(h); err == nil {
			t.Errorf("hash with %s accepted", params)
		}
	}
}
