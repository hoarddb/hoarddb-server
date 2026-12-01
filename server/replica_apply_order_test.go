package server

import ()

func putRequest(bucket, key string) InsertRequest {
	return InsertRequest{
		Database:     testDatabase,
		Bucket:       bucket,
		Key:          key,
		Data:         map[string]interface{}{"key": key},
		WriteConcern: "majority",
	}
}
