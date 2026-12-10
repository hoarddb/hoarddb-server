package transport

// LOG_SYNC and LOG_SYNC_REPLY are the two kinds of sync_database and of an alter to durable: the
// entry node asks every member to make its log durable through
// everything it has appended, and each member answers once it has. Both ride the data channel. The
// bytes are 0x33 and 0x34 because 0x31 and 0x32 are the read index.
const (
	// KindLogSync is LOG_SYNC: an empty body. The envelope's database names the database asked about,
	// its slot is 0 and its StateSeq is the sender's applied state seq, which the receiver waits for.
	KindLogSync byte = 0x33
	// KindLogSyncReply is LOG_SYNC_REPLY: [status:1], 0 OK then [syncedSeq:8], or 1 REFUSED then
	// [len:2][message].
	KindLogSyncReply byte = 0x34
)
