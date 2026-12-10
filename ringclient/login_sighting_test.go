package ringclient

import (
	"errors"
	"testing"
	"time"
)

// The lag rule's sighting: a successful login on the current salt
// clears a foreign-salt sighting, so two lagging nodes seen more than the grace apart while they
// serve the same old salt do not end a login whose password never changed; and a sighting seen
// again inside the grace does not restart the grace.

// TestASuccessOnTheCurrentSaltClearsAStaleSighting: lagging node one at t=0, a login on the
// current salt at t=1 s, lagging node two with the same old salt at t=6 s: that dial fails alone,
// and the login still logs in on the current node. Break: never clear the sighting; red (the third
// dial ends the login with ErrPasswordChanged, its sighting being both older than the grace and
// from another node).
func TestASuccessOnTheCurrentSaltClearsAStaleSighting(t *testing.T) {
	login := NewLogin(fakeUser, fakePassword)
	clock := withClock(login)
	current := honestServer(t)
	if _, err := dialLogin(t, current, login); err != nil {
		t.Fatal(err)
	}
	laggingOne, laggingTwo := laggingServer(t), laggingServer(t)
	if _, err := dialLogin(t, laggingOne, login); err == nil || errors.Is(err, ErrPasswordChanged) {
		t.Fatalf("the first lagging node: %v, want a retryable refusal of that dial", err)
	}
	clock.advance(time.Second)
	if _, err := dialLogin(t, current, login); err != nil {
		t.Fatalf("the current node after a lagging one: %v", err)
	}
	clock.advance(5 * time.Second)
	if _, err := dialLogin(t, laggingTwo, login); err == nil || errors.Is(err, ErrPasswordChanged) {
		t.Fatalf("a second lagging node six seconds after the first, with a login on the current salt between them: %v, want a retryable refusal of that dial only", err)
	}
	if _, err := dialLogin(t, current, login); err != nil {
		t.Fatalf("the current node after the second lagging one: %v; the password never changed", err)
	}
}

// TestASightingInsideTheGraceDoesNotRestartIt: the same old salt from one node at t=0, t=3 s and
// t=5 s, with no login on the current salt between them: the grace counts from the first sighting,
// so the third ends the login. Break: restart the grace at every sighting; red (the third dial is
// only 2 s after the second).
func TestASightingInsideTheGraceDoesNotRestartIt(t *testing.T) {
	login := NewLogin(fakeUser, fakePassword)
	clock := withClock(login)
	if _, err := dialLogin(t, honestServer(t), login); err != nil {
		t.Fatal(err)
	}
	lagging := laggingServer(t)
	for _, step := range []time.Duration{0, 3 * time.Second} {
		clock.advance(step)
		if _, err := dialLogin(t, lagging, login); err == nil || errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("a sighting inside the grace: %v, want a retryable refusal", err)
		}
	}
	clock.advance(2 * time.Second)
	if _, err := dialLogin(t, lagging, login); !errors.Is(err, ErrPasswordChanged) {
		t.Fatalf("five seconds after the first sighting: %v, want ErrPasswordChanged", err)
	}
}
