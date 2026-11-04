package proto

import "strings"

// Limits on node paths and data.
const (
	MaxPathLen  = 1024    // bytes
	MaxDataSize = 1 << 20 // 1 MiB
)

// ValidatePath returns OK for a well-formed absolute path and ErrBadArguments
// otherwise. A valid path starts with "/", is at most MaxPathLen bytes, has no
// trailing "/" (except the root), no empty, "." or ".." components and no NUL.
func ValidatePath(p string) ErrCode {
	if p == "/" {
		return OK
	}
	if len(p) < 2 || len(p) > MaxPathLen || p[0] != '/' || strings.IndexByte(p, 0) >= 0 {
		return ErrBadArguments
	}
	for _, part := range strings.Split(p[1:], "/") {
		if part == "" || part == "." || part == ".." {
			return ErrBadArguments
		}
	}
	return OK
}

// Split returns the parent path and last component of a valid non-root path.
func Split(p string) (parent, name string) {
	i := strings.LastIndexByte(p, '/')
	if i == 0 {
		return "/", p[1:]
	}
	return p[:i], p[i+1:]
}
