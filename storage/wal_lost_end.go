package storage

import (
	"fmt"
	"log/slog"
)

// A log whose segments hold no entry, with segment 1 gone, has lost its end:
// retention keeps the last segment that holds an entry, so that segment's
// entries were lost after they were durable. Nothing on disk then names a
// sequence near the ones the log gave, and the chain file's floor is as old as
// the log's last open (BUG-1276, BUG-1281). The open and the repair both pass
// over an overestimate of what the log can have given, recorded as a skip of
// one sequence, the guessed end itself: every sequence below it reads as below
// the horizon, since the log cannot tell a pruned one from a lost one.

// guessedEnd is the skip that records through as the guessed end of a log that
// lost its real one.
func guessedEnd(through uint64) WALSkip { return WALSkip{After: through - 1, Through: through} }

// isGuessedEnd reports whether skip has guessedEnd's shape. FastForward by one
// sequence, and a repair that discarded one, have it too.
func (s WALSkip) isGuessedEnd() bool { return s.Through-s.After == 1 }

// passOverLostEnd adds a guessed end to record when plan found that the log
// lost its end, and makes it durable before the plan's cuts remove the only
// sign of the loss. A log that has given nothing since an earlier guess or a
// repair keeps that end: endsAtFloor says so, and only that does. The segments
// look the same when a session appended and then lost every entry with no torn
// byte left.
func (w *WAL) passOverLostEnd(segments []segmentRef, plan walOpenPlan, record *walChainRecord) error {
	if len(segments) == 0 || segments[0].index <= 1 || plan.tailPath != "" || record.endsAtFloor {
		return nil
	}
	// The newest segment and any empty one below it count as gone too: what
	// they held is lost.
	end := record.floor() + goneSegmentsEntryBound(segments[len(segments)-1].index+1, 0)
	record.skips = append(record.skips, guessedEnd(end))
	record.endsAtFloor = true
	slog.Warn(fmt.Sprintf("the log in %s holds no readable entry, and its older segments were removed, so where it ended is not known; "+
		"every sequence up to %d is passed over so none is given to a different write", w.dir, end))
	if len(record.links) == 0 {
		// A chain file without a link cannot be read. The open's own link
		// carries the skip.
		return nil
	}
	if err := writeIncarnationChain(w.dir, *record); err != nil {
		return fmt.Errorf("recording that the log in %s passes over sequences up to %d: %w", w.dir, end, err)
	}
	return nil
}

// leaveRecordedEnd makes it durable that the log goes on from its recorded end,
// before the first entry after that end is written: a crash between the two
// costs one more guess, where the other order could lose the entry unseen. It
// runs under mu, once for each guess or repair.
func (w *WAL) leaveRecordedEnd() error {
	record := w.chainRecord()
	record.endsAtFloor = false
	if err := writeIncarnationChain(w.dir, record); err != nil {
		return fmt.Errorf("recording that the log in %s goes on after sequence %d: %w", w.dir, w.lastSeq, err)
	}
	w.endsAtFloor = false
	return nil
}

// GivenBelowGuessedEnd reports whether the log's entries below first were lost
// and not removed by retention: first directly follows a guessed end. given is
// then the highest sequence below it that the chain file records as given or
// passed over, a lower bound of where the log really ended.
func (w *WAL) GivenBelowGuessedEnd(first uint64) (given uint64, lost bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	guesses := make(map[uint64]bool)
	for _, skip := range w.skips {
		if skip.isGuessedEnd() {
			guesses[skip.Through] = true
		} else if skip.Through < first {
			given = max(given, skip.Through)
		}
	}
	if first == 0 || !guesses[first-1] {
		return 0, false
	}
	for _, link := range w.incarnations {
		// The link of an open that guessed, or found the log still empty after
		// it, has the guess for its base.
		if link.Base < first && !guesses[link.Base] {
			given = max(given, link.Base)
		}
	}
	return given, true
}
