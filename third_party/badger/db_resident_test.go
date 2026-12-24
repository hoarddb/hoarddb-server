/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Added by the hoardDB project, 2026-12: the test of DB.ResidentBytes, change 16. See
 * hoardDB/third_party/README.md.
 */

package badger

import (
	"fmt"
	"testing"
)

// TestResidentBytesCountsMemtableAndTables pins the one number hoardDB's memory cap reads:
// DB.Size is 0 in InMemory mode, so a cap built on it would never trip.
func TestResidentBytesCountsMemtableAndTables(t *testing.T) {
	db, err := Open(DefaultOptions("").WithInMemory(true).WithLogger(nil))
	if err != nil {
		t.Fatalf("opening an in-memory store: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("closing: %v", err)
		}
	}()
	empty := db.ResidentBytes()
	value := make([]byte, 1024)
	if err := db.Update(func(txn *Txn) error {
		for i := 0; i < 200; i++ {
			if err := txn.Set([]byte(fmt.Sprintf("key-%04d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("writing 200 KiB: %v", err)
	}
	filled := db.ResidentBytes()
	if filled-empty < 200*1024 {
		t.Fatalf("ResidentBytes grew from %d to %d after 200 KiB of values, want at least 200 KiB more", empty, filled)
	}
}
