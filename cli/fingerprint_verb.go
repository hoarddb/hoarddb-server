package cli

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/hoarddb/hoarddb-server/transport"
)

const fingerprintUsage = "usage: hoarddb fingerprint <path-to-server.crt>\n" +
	"       prints the SHA256:<64 hex> pin for --fingerprint; the certificate is at <data_dir>/keys/server.crt on the server's host"

// fingerprintVerb is the 'fingerprint' verb on the Invocation's streams.
func fingerprintVerb(inv Invocation, args []string) int {
	return runFingerprintVerb(args, inv.Stdout, inv.Stderr)
}

// runFingerprintVerb prints the fingerprint of a server certificate file, offline. The certificate
// is public material; the verb never opens the key file beside it, and refuses a file whose PEM
// block is not a CERTIFICATE so a key file handed over by mistake is not parsed for its key.
func runFingerprintVerb(args []string, stdout, stderr io.Writer) int {
	// The verb takes no flags; the flag set refuses an unknown one in the words every verb uses
	// and answers -h.
	flagSet := flag.NewFlagSet("hoarddb fingerprint", flag.ContinueOnError)
	flagSet.SetOutput(stderr)
	flagSet.Usage = func() { _, _ = fmt.Fprintln(stderr, fingerprintUsage) }
	if err := flagSet.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return ExitOK
		}
		return ExitUsage
	}
	if flagSet.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, fingerprintUsage)
		return ExitUsage
	}
	pub, err := readCertificateKey(flagSet.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s\n%s\n", terminalSafeText(err.Error()), fingerprintUsage)
		return ExitUsage
	}
	_, _ = fmt.Fprintln(stdout, transport.Fingerprint(pub))
	return ExitOK
}

// readCertificateKey returns the ed25519 public key of the first certificate in a PEM file.
func readCertificateKey(path string) (ed25519.PublicKey, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read %s: %s. Pass the server's certificate, <data_dir>/keys/server.crt", path, describeFSError(err))
	}
	block, _ := pem.Decode(content)
	if block == nil {
		return nil, fmt.Errorf("%s is not a PEM file. Pass the server's certificate, <data_dir>/keys/server.crt", path)
	}
	if block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("%s holds a PEM %q block, not a certificate. Pass <data_dir>/keys/server.crt, never server.key", path, block.Type)
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%s is not a valid certificate: %w", path, err)
	}
	pub, ok := certificate.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, errors.New(path + " has a key that is not ed25519; hoardDB servers present ed25519 certificates, so this is not a server certificate")
	}
	return pub, nil
}
