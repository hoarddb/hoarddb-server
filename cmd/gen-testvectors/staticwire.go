package main

// The server-less vectors (frame, trust and decode-static) carry payloads the
// generator builds itself. They declare those payloads here, with the tags the
// published vectors carry, so the rows depend on no type from server/proto.go:
// that file goes when the legacy protocol does (D2c), and a static row must not
// go with it. Tags, names and field order are the published bytes — changing
// one changes every driver's decoder, so this file is part of the wire
// contract (the vectors-ring-only-plan record, slice 1).

// wireError is an ERROR frame's payload: the fields the published rows set,
// in the order the server has always encoded them. The ring has no TIMEOUT code
// and refuses an unstamped write with UNAVAILABLE carrying no write_outcome, so
// the rows that once set those fields are retired
// (testdata/retired-single-engine-rows.txt).
type wireError struct {
	Code           int    `bson:"code"`
	Message        string `bson:"message"`
	MaxResultBytes int64  `bson:"max_result_bytes,omitempty"`
	RetainedBytes  int64  `bson:"retained_bytes,omitempty"`
}

// wireAuthFail is an AUTH_FAIL frame's payload.
type wireAuthFail struct {
	Reason  uint8  `bson:"reason"`
	Message string `bson:"message,omitempty"`
}

// wireFindRequest is the payload of the frame row that carries a BSON body.
type wireFindRequest struct {
	Database string `bson:"database"`
	Bucket   string `bson:"bucket"`
	Key      string `bson:"key"`
}
