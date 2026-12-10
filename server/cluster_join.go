package server

// bucketServed is bucketStoreOpen without the bucket's lock, for the read path
// (query-pipelining spec §3.5, I-1): the id is stored once the bucket's files
// are in place, and readView serves a bucket on the same load. A false answer
// can be a bucket mid-materialise; a caller that must wait for one asks
// bucketStoreOpen.
func (s *Server) bucketServed(database, bucket string) bool {
	facts, held := s.peekBucket(database, bucket)
	return held && facts.id != 0
}
