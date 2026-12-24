package wire

import (
	"reflect"
	"slices"
	"strings"
)

// RingAdminRequestMembers returns, sorted, every top-level member name a RING_ADMIN request of
// any command may carry. It is read from the documents the codec writes and reads (each
// command's request struct and the user commands' member lists), so the driver vectors'
// allowed_fields can be checked against the codec instead of a second hand-kept list.
func RingAdminRequestMembers() []string {
	seen := map[string]bool{"cmd": true}
	for _, cmd := range strings.FieldsFunc(strings.ReplaceAll(adminCommands, " or ", ", "), func(r rune) bool { return r == ',' || r == ' ' }) {
		if members, isUser := userMembers[cmd]; isUser {
			for _, member := range members {
				seen[member] = true
			}
			continue
		}
		// seedingDocOf reads *Slot for the action commands and alter_cluster reads *StaleReads; any
		// value selects the same struct.
		var slot int32
		var staleReads bool
		doc := reflect.TypeOf(adminDocOf(RingAdminRequest{Cmd: cmd, Slot: &slot, StaleReads: &staleReads}))
		for i := range doc.NumField() {
			name, _, _ := strings.Cut(doc.Field(i).Tag.Get("bson"), ",")
			if name != "" && name != "-" {
				seen[name] = true
			}
		}
	}
	members := make([]string, 0, len(seen))
	for member := range seen {
		members = append(members, member)
	}
	slices.Sort(members)
	return members
}
