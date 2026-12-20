package tower

import (
	"fmt"
	"os/user"
	"strconv"
	"strings"
	"syscall"
)

// resolveCredential resolves optional node user/group configuration into a
// process credential. An empty user means no privilege drop (nil credential).
// Group defaults to the user's primary group; omitted supplementary groups are
// cleared by the Go runtime during credential setup.
func resolveCredential(userSpec, groupSpec string) (*syscall.Credential, error) {
	userSpec = strings.TrimSpace(userSpec)
	groupSpec = strings.TrimSpace(groupSpec)
	if userSpec == "" {
		if groupSpec != "" {
			return nil, fmt.Errorf("group %q requires user", groupSpec)
		}
		return nil, nil
	}

	var uid, defaultGid uint32
	haveDefaultGid := false
	if id, ok := parseUnixID(userSpec); ok {
		uid = id
		if u, err := user.LookupId(userSpec); err == nil {
			gid, err := parseIDField("gid", u.Gid)
			if err != nil {
				return nil, err
			}
			defaultGid = gid
			haveDefaultGid = true
		}
	} else {
		u, err := user.Lookup(userSpec)
		if err != nil {
			return nil, fmt.Errorf("lookup user %q: %w", userSpec, err)
		}
		parsedUID, err := parseIDField("uid", u.Uid)
		if err != nil {
			return nil, err
		}
		parsedGID, err := parseIDField("gid", u.Gid)
		if err != nil {
			return nil, err
		}
		uid = parsedUID
		defaultGid = parsedGID
		haveDefaultGid = true
	}

	var gid uint32
	switch {
	case groupSpec == "":
		if !haveDefaultGid {
			return nil, fmt.Errorf("group is required for numeric user %q", userSpec)
		}
		gid = defaultGid
	default:
		if id, ok := parseUnixID(groupSpec); ok {
			gid = id
		} else {
			g, err := user.LookupGroup(groupSpec)
			if err != nil {
				return nil, fmt.Errorf("lookup group %q: %w", groupSpec, err)
			}
			parsedGID, err := parseIDField("gid", g.Gid)
			if err != nil {
				return nil, err
			}
			gid = parsedGID
		}
	}
	return &syscall.Credential{Uid: uid, Gid: gid}, nil
}

func parseUnixID(raw string) (uint32, bool) {
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(n), true
}

func parseIDField(name, raw string) (uint32, error) {
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", name, raw, err)
	}
	return uint32(n), nil
}
