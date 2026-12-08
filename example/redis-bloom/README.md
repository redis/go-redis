# RedisBloom example for go-redis

This is an example for
[Bloom, Cuckoo, Count-Min, Top-K](https://redis.uptrace.dev/guide/bloom-cuckoo-count-min-top-k.html)
article.

To run it, you need a Redis server with the
[probabilistic data structures](https://redis.io/docs/latest/develop/data-types/probabilistic/)
(RedisBloom), which are part of Redis Open Source:

```shell
go run .
```
