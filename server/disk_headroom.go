package server

// diskFreeBytes is the statfs-backed free-space probe restore's per-bucket
// headroom check (dump-restore-spec.md §9.1/§11/§19 A-15) uses: unlike the
// join guard's percentage, the check needs an absolute byte count to compare
// against a multiplier of the bucket's raw dump bytes. It is a package
// variable so a deterministic test overrides it rather than filling a real
// disk (dump-restore-build.md trap #10; see restore_test.go).
var diskFreeBytes = diskFreeBytesStatfs
