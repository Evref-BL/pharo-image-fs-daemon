# Agent guide for pharo-image-fs-daemon

Read `README.md` first. This repository is the Go daemon only: the Pharo
side, from projecting source to compiling it, lives in `pharo-image-fs`. The
daemon parses no Pharo code.

## Validation

- `go test ./...` and `go vet ./...`.
- `go test -tags fusetest ./pkg/mount` runs the Linux adapter's tests
  anywhere, without mounting.
- Never set `PIFS_MOUNT_TEST=1` outside CI or a machine you can throw away:
  those tests drive the kernel's NFS or FUSE client, and a Mac running them
  once panicked.

## Issues and pull requests

Read `CONTRIBUTING.md` before opening either. `gh issue create --body` and
`gh pr create --body` skip the forms in `.github/`: write their headings
yourself.
