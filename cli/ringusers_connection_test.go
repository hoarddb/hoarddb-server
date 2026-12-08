package cli

import (
	"bytes"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingRelay is a loopback TCP relay in front of a ring server that counts the connections it
// accepts, so a test can see how many connections a session opens.
type countingRelay struct {
	listener net.Listener
	accepted atomic.Int64
	wg       sync.WaitGroup
}

// startCountingRelay listens on a free loopback port and forwards every connection to target.
func startCountingRelay(t *testing.T, target string) *countingRelay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relay := &countingRelay{listener: listener}
	relay.wg.Add(1)
	go func() {
		defer relay.wg.Done()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			relay.accepted.Add(1)
			relay.wg.Add(1)
			go func() {
				defer relay.wg.Done()
				relay.pipe(client, target)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		relay.wg.Wait()
	})
	return relay
}

// pipe copies both ways between client and a fresh connection to target until either side ends.
func (r *countingRelay) pipe(client net.Conn, target string) {
	defer func() { _ = client.Close() }()
	server, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer func() { _ = server.Close() }()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(server, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, server); done <- struct{}{} }()
	<-done
	_ = client.Close()
	_ = server.Close()
	<-done
}

func (r *countingRelay) addr() string { return r.listener.Addr().String() }

// TestUserStatementsOpenNoConnectionOfTheirOwn: a session that runs user
// statements opens no more connections than one that runs only show databases. A separate users
// connection would dial one more.
func TestUserStatementsOpenNoConnectionOfTheirOwn(t *testing.T) {
	addr := u52LiveServer(t)
	relay := startCountingRelay(t, addr)
	passwords := u80Passwords(t, "ada-s3cret-password")
	run := func(script string) int64 {
		t.Helper()
		before := relay.accepted.Load()
		var out, errOut bytes.Buffer
		args := []string{"-insecure", "-address", relay.addr(), "-user", "root", "-password=" + u80RootPassword, "-password-file", passwords}
		status := RunMain(Invocation{Args: args, Stdin: strings.NewReader(script), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
		if status != ExitOK {
			t.Fatalf("status %d\nstdout %q\nstderr %q", status, out.String(), errOut.String())
		}
		return relay.accepted.Load() - before
	}
	plain := run("show databases\n")
	users := run("show databases\ncreate user ada roles [reader@app]\nshow users\ngrant role writer@app to ada\nuser describe ada\n")
	if users != plain {
		t.Fatalf("a session with user statements opened %d connections, one with show databases alone %d: the user statements must ride the session's own connection", users, plain)
	}
}

// TestAUserStatementOnAStoppedNodeFailsLikeAnyStatement: with the node gone after
// the session connected, show users fails with the same exit as show databases, and its text names
// no client library and no connection of its own.
func TestAUserStatementOnAStoppedNodeFailsLikeAnyStatement(t *testing.T) {
	exitOf := func(statement string) (int, string) {
		t.Helper()
		addr, service := startRingTestService(t, reserveLoopbackPort)
		var stopOnce sync.Once
		var stopErr error
		stop := func() error { stopOnce.Do(func() { stopErr = service.Stop() }); return stopErr }
		t.Cleanup(func() { _ = stop() })
		stdinReader, stdinWriter := io.Pipe()
		stdout, stderr := &syncBuffer{}, &syncBuffer{}
		args := []string{"-insecure", "-address", addr, "-user", "root", "-password=" + u80RootPassword}
		status := make(chan int, 1)
		go func() {
			status <- RunMain(Invocation{Args: args, Stdin: stdinReader, Stdout: stdout, Stderr: stderr, Getenv: func(string) string { return "" }})
		}()
		deadline := time.Now().Add(60 * time.Second)
		for !strings.Contains(stdout.String(), "Connected to") {
			if time.Now().After(deadline) {
				_ = stdinWriter.Close()
				t.Fatalf("the session never connected: stdout %q stderr %q", stdout.String(), stderr.String())
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(stdinWriter, statement+"\n"); err != nil {
			t.Fatal(err)
		}
		if err := stdinWriter.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case exit := <-status:
			return exit, stderr.String()
		case <-time.After(2 * time.Minute):
			t.Fatalf("%s on a stopped node did not end: stderr %q", statement, stderr.String())
		}
		return 0, ""
	}
	usersExit, usersText := exitOf("show users")
	databasesExit, databasesText := exitOf("show databases")
	t.Logf("show users: exit %d, %q", usersExit, usersText)
	t.Logf("show databases: exit %d, %q", databasesExit, databasesText)
	if usersExit == ExitOK || usersExit != databasesExit {
		t.Errorf("show users exited %d and show databases %d on a stopped node; want the same non-zero exit", usersExit, databasesExit)
	}
	for _, text := range []string{usersText, databasesText} {
		for _, banned := range []string{"ringclient", "Options", "user statements"} {
			if strings.Contains(text, banned) {
				t.Errorf("the failure names %q: %q", banned, text)
			}
		}
	}
}
