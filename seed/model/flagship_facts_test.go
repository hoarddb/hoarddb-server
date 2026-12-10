package model

import "testing"

// storeSizes counts the elements each (bucket, owner, store) holds in a generated layout, so a
// test can state a fact as "u7's Followers holds 8" the way the flagship example's README does.
func storeSizes(g *Generator) map[string]int {
	sizes := map[string]int{}
	for unit := range g.Units() {
		for _, element := range unit.Elements {
			sizes[element.Bucket+"/"+element.Owner+"/"+element.Store]++
		}
	}
	return sizes
}

// TestSocialSeedHoldsTheFactsTheFlagshipAsserts: clients/examples/07-social-feed/README.md prints
// these numbers from a live server. When the seed changes, this fails before the example does.
func TestSocialSeedHoldsTheFactsTheFlagshipAsserts(t *testing.T) {
	g := mustNew(t, Social, 1, 1)
	sizes := storeSizes(g)
	cases := []struct {
		store string
		want  int
	}{
		{"User/u7/Followers", 8},
		{"User/u21/Following", 5},
		{"User/u7/Feed", 40},
		{"User/u7/Inbox", 40},
		{"User/u14/Inbox", 120},
		{"User/u15/Inbox", 120},
		{"User/u7/Notifications", 67},
		{"User/u15/Likes", 64},
		{"User/u30/Following", 2},
		{"User/u7/Settings", 3},
		{"Group/g6/Wall", 5},
		{"User/u7/Drafts", 0},
	}
	for _, tc := range cases {
		if got := sizes[tc.store]; got != tc.want {
			t.Errorf("%s holds %d elements, the example asserts %d", tc.store, got, tc.want)
		}
	}
	if posts := g.Counts()["Post"]; posts != 1600 {
		t.Errorf("%d posts, the example asserts 1600 (the next id, p1600, is free)", posts)
	}
}

// TestChatSeedHoldsTheFactsTheFlagshipAsserts: the same, for clients/examples/08-chat-rooms.
func TestChatSeedHoldsTheFactsTheFlagshipAsserts(t *testing.T) {
	sizes := storeSizes(mustNew(t, Chat, 1, 1))
	cases := []struct {
		store string
		want  int
	}{
		{"Room/r11/Members", 8},
		{"Room/r11/Messages", 100},
		{"Room/r5/Messages", 100},
		{"Room/r7/Members", 7},
		{"User/u36/Rooms", 20},
		{"User/u2/Rooms", 20},
	}
	for _, tc := range cases {
		if got := sizes[tc.store]; got != tc.want {
			t.Errorf("%s holds %d elements, the example asserts %d", tc.store, got, tc.want)
		}
	}
}
