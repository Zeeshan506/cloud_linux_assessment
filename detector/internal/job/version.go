package job

import (
	"os"
	"syscall"

	"cldetector/internal/model"
)

// VersionOf derives the version identity of a file from its lstat result (D-033): device+inode
// (atomic replace), size, nanosecond mtime (any rewrite) and the exec bit (chmod +x).
func VersionOf(fi os.FileInfo) model.Version {
	v := model.Version{Size: fi.Size(), MtimeNs: fi.ModTime().UnixNano(), Exec: fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		v.Dev, v.Ino = uint64(st.Dev), uint64(st.Ino)
	}
	return v
}
