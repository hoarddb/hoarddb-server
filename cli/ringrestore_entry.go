package cli

// restoreEntry is the verb entry of `hoarddb restore`. A --verify among the arguments runs
// the file check, which needs no server; anything else is the ring restore.
func restoreEntry(inv Invocation, args []string) int {
	if wantsRestoreVerify(args) {
		return runRestoreVerify(args, inv.Stdout, inv.Stderr)
	}
	return restoreRingVerb(inv, args)
}

// wantsRestoreVerify reports whether args ask for the file check: a -verify or --verify
// before any "--". After the terminator the flag package reads every word as a positional
// one, so a file that happens to be named --verify is a path, not the flag.
func wantsRestoreVerify(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			return false
		}
		if arg == "-verify" || arg == "--verify" {
			return true
		}
	}
	return false
}
