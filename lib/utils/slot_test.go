package utils

import "testing"

// TestRedisClusterSlot 校验与 Redis Cluster 规范一致的 slot 计算。
// 参考值可以通过 `redis-cli CLUSTER KEYSLOT <key>` 得到。
func TestRedisClusterSlot(t *testing.T) {
	cases := map[string]uint32{
		"foo": 12182,
		"bar": 5061,
	}
	for key, want := range cases {
		if got := RedisClusterSlot(key); got != want {
			t.Errorf("RedisClusterSlot(%q) = %d, want %d", key, got, want)
		}
	}
}

// TestRedisPartitionKey 校验 {hashtag} 提取规则。
func TestRedisPartitionKey(t *testing.T) {
	cases := map[string]string{
		"plain":                "plain",
		"{user1000}.following": "user1000",
		"{user1000}.followers": "user1000",
		"prefix{tag}suffix":    "tag",
		"a{}b":                 "a{}b", // 空 hashtag 不生效
		"no{open":              "no{open",
		"no}close{tag}":        "tag",
		"{a}{b}":               "a",
	}
	for key, want := range cases {
		if got := RedisPartitionKey(key); got != want {
			t.Errorf("RedisPartitionKey(%q) = %q, want %q", key, got, want)
		}
	}
	if RedisClusterSlot("{user1000}.following") != RedisClusterSlot("{user1000}.followers") {
		t.Fatal("keys with the same hashtag must map to the same slot")
	}
}
