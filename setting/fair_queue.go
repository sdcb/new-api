package setting

import (
	"regexp"
	"strings"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
)

const FairQueueOption = "ModelConcurrencyPools"

type ConcurrencyPool struct {
	Name     string   `json:"name"`
	Mode     string   `json:"mode"`
	Models   []string `json:"models"`
	Target   int      `json:"target"`
	Limit    int      `json:"limit"`
	Reserve  int      `json:"reserve"`
	MaxQueue int      `json:"max_queue"`
	PerUser  int      `json:"per_user"`
	Wait     int      `json:"wait_seconds"`
}

var poolName = regexp.MustCompile("^[a-zA-Z0-9_-]{1,48}$")

type PoolIndex map[string]*ConcurrencyPool

var pools atomic.Pointer[PoolIndex]

func ParsePools(value string) (PoolIndex, error) {
	var list []ConcurrencyPool
	if len(value) > 65536 || common.UnmarshalJsonStr(value, &list) != nil || list == nil || len(list) > 32 {
		return nil, common.NewMessage("Expected a list of up to 32 concurrency pools")
	}
	names := map[string]bool{}
	index := PoolIndex{}
	for i := range list {
		p := &list[i]
		if !poolName.MatchString(p.Name) || names[p.Name] || len(p.Models) == 0 || len(p.Models) > 128 ||
			(p.Mode != "off" && p.Mode != "shadow" && p.Mode != "enforce") ||
			p.Target < 1 || p.Limit < p.Target || p.Limit > 256 || p.Reserve < 0 || p.Reserve > p.Target ||
			p.MaxQueue < 1 || p.MaxQueue > 256 || p.PerUser < 1 || p.PerUser > p.MaxQueue || p.Wait < 1 || p.Wait > 60 {
			return nil, common.NewMessage("Invalid concurrency pool settings or duplicate pool name")
		}
		names[p.Name] = true
		for _, m := range p.Models {
			if m == "" || strings.TrimSpace(m) != m || len(m) > 256 || index[m] != nil {
				return nil, common.NewMessage("Each model must belong to exactly one concurrency pool")
			}
			index[m] = p
		}
	}
	return index, nil
}

func UpdatePools(value string) error {
	index, err := ParsePools(value)
	if err == nil {
		pools.Store(&index)
	}
	return err
}

func PoolFor(model string) *ConcurrencyPool {
	if index := pools.Load(); index != nil {
		return (*index)[model]
	}
	return nil
}
