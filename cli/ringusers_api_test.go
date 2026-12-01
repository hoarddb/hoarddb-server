package cli

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

func TestRingFailureReadsADriverRefusal(t *testing.T) {
	failure := ringFailure(&ring.Error{Code: ringwire.CodeNotFound, Message: "no such bucket"})
	if failure.Code != "NOT_FOUND" || failure.Exit != ringwire.CodeNotFound.Exit() {
		t.Fatalf("code %q exit %d, want NOT_FOUND and %d", failure.Code, failure.Exit, ringwire.CodeNotFound.Exit())
	}
	if failure.Message != "no such bucket" {
		t.Fatalf("message %q", failure.Message)
	}
}

func TestRingFailureStripsTheDriverPrefix(t *testing.T) {
	failure := ringFailure(errors.New("ring: bucket handle is closed"))
	if failure.Message != "bucket handle is closed" || failure.Exit != ExitRefused {
		t.Fatalf("message %q exit %d", failure.Message, failure.Exit)
	}
}

func TestRingFailureStillReadsAUserRefusal(t *testing.T) {
	refusal := &ringclient.Error{Code: cluster.CodeNotFound, Message: "there is no user \"x\""}
	failure := ringFailure(fmt.Errorf("wrapped: %w", refusal))
	if failure.Code != "NOT_FOUND" || failure.Exit != cluster.CodeNotFound.Exit() {
		t.Fatalf("code %q exit %d", failure.Code, failure.Exit)
	}
	plain := ringFailure(errors.New("ringclient: user link lost"))
	if plain.Message != "user link lost" {
		t.Fatalf("message %q, want the ringclient prefix stripped", plain.Message)
	}
}

type closingUsers struct {
	RingUsers
	closed int
}

func (u *closingUsers) Close() error { u.closed++; return nil }

func TestTheUsersLinkDialsOnceAndAgainAfterAFailure(t *testing.T) {
	dials := 0
	failNext := true
	var opened []*closingUsers
	link := newRingUsersLink(func(context.Context) (ringUsersClient, error) {
		dials++
		if failNext {
			failNext = false
			return nil, errors.New("ringclient: connecting: refused")
		}
		users := &closingUsers{}
		opened = append(opened, users)
		return users, nil
	})
	ctx := context.Background()
	if _, err := link.get(ctx); err == nil {
		t.Fatal("the first dial fails, get must say so")
	}
	first, err := link.get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := link.get(ctx)
	if err != nil || first != second {
		t.Fatalf("a live link is reused: %v", err)
	}
	if dials != 2 {
		t.Fatalf("%d dials, want 2 (one failed, one kept)", dials)
	}
	if err := link.Close(); err != nil || opened[0].closed != 1 {
		t.Fatalf("Close closed %d times, err %v", opened[0].closed, err)
	}
	if err := link.Close(); err != nil || opened[0].closed != 1 {
		t.Fatalf("a second Close must not close again")
	}
}
