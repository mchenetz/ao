package orchestrator

import (
	"hash/fnv"
	"strings"
)

func ownsTenant(tenantID string, shardIndex, shardTotal int) bool {
	if shardTotal <= 1 {
		return true
	}
	if shardIndex < 0 || shardIndex >= shardTotal {
		return true
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(strings.TrimSpace(tenantID)))
	return int(h.Sum32()%uint32(shardTotal)) == shardIndex
}

func ownerShardForTenant(tenantID string, shardTotal int) int {
	if shardTotal <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(strings.TrimSpace(tenantID)))
	return int(h.Sum32() % uint32(shardTotal))
}
