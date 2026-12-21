module github.com/redis/go-redis/example/digest-optimistic-locking

go 1.26.0

replace github.com/redis/go-redis/v9 => ../..

require github.com/redis/go-redis/v9 v9.25.0

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/zeebo/xxh3 v1.2.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)
