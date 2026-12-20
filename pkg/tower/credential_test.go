package tower

import (
	"os/user"
	"strconv"
	"strings"
	"testing"
)

func TestResolveCredential(t *testing.T) {
	cred, err := resolveCredential("", "")
	if err != nil || cred != nil {
		t.Fatalf("empty credential = %v, %v; want nil, nil", cred, err)
	}
	cred, err = resolveCredential("1234", "2345")
	if err != nil {
		t.Fatalf("numeric credential: %v", err)
	}
	if cred.Uid != 1234 || cred.Gid != 2345 {
		t.Fatalf("numeric credential = %+v", cred)
	}
	if _, err := resolveCredential("", "2345"); err == nil {
		t.Fatal("accepted group without user")
	}
	if _, err := resolveCredential("definitely-no-such-user-pneumo", ""); err == nil {
		t.Fatal("accepted unknown user")
	}
	if _, err := resolveCredential("1234", "definitely-no-such-group-pneumo"); err == nil {
		t.Fatal("accepted unknown group")
	}
}

func TestResolveCredentialCurrentUserPrimaryGroup(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Skipf("user.Current unavailable: %v", err)
	}
	cred, err := resolveCredential(u.Username, "")
	if err != nil {
		t.Fatalf("resolve current user: %v", err)
	}
	wantUID, _ := strconv.ParseUint(u.Uid, 10, 32)
	wantGID, _ := strconv.ParseUint(u.Gid, 10, 32)
	if cred.Uid != uint32(wantUID) || cred.Gid != uint32(wantGID) {
		t.Fatalf("credential = %d:%d, want %d:%d", cred.Uid, cred.Gid, wantUID, wantGID)
	}
}

func TestConfigGroupRequiresUser(t *testing.T) {
	_, err := ParseConfig(`node_id = "n"
metrics_addr = "127.0.0.1:0"
group = "staff"
`)
	if err == nil || !strings.Contains(err.Error(), "group requires user") {
		t.Fatalf("ParseConfig group-only error = %v", err)
	}
}
