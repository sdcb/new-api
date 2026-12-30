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
	Models   []string `json:"models,omitempty"`
	Channels []int    `json:"channels,omitempty"`
	Target   int      `json:"target"`
	Limit    int      `json:"limit"`
	Reserve  int      `json:"reserve"`
	MaxQueue int      `json:"max_queue"`
	PerUser  int      `json:"per_user"`
	Wait     int      `json:"wait_seconds"`
}

var poolName = regexp.MustCompile("^[a-zA-Z0-9_-]{1,48}$")

type PoolIndex struct {
	Models   map[string]*ConcurrencyPool
	Channels map[int]*ConcurrencyPool
	List     []ConcurrencyPool
}

var pools atomic.Pointer[PoolIndex]

func ParsePools(value string) (*PoolIndex, error) {
	var list []ConcurrencyPool
	if len(value) > 65536 || common.UnmarshalJsonStr(value, &list) != nil || list == nil || len(list) > 32 {
		return nil, common.NewMessage("Expected a list of up to 32 concurrency pools")
	}
	names := map[string]bool{}
	index := &PoolIndex{Models: make(map[string]*ConcurrencyPool), Channels: make(map[int]*ConcurrencyPool)}
	for i := range list {
		p := &list[i]
		if !poolName.MatchString(p.Name) || names[p.Name] || (len(p.Models) == 0) == (len(p.Channels) == 0) || len(p.Models)+len(p.Channels) > 128 ||
			(p.Mode != "off" && p.Mode != "shadow" && p.Mode != "enforce") ||
			p.Target < 1 || p.Limit < p.Target || p.Limit > 256 || p.Reserve < 0 || p.Reserve > p.Target ||
			p.MaxQueue < 1 || p.MaxQueue > 256 || p.PerUser < 1 || p.PerUser > p.MaxQueue || p.Wait < 1 || p.Wait > 60 {
			return nil, common.NewMessage("Invalid concurrency pool settings or duplicate pool name")
		}
		names[p.Name] = true
		for _, id := range p.Channels {
			if id <= 0 || index.Channels[id] != nil {
				return nil, common.NewMessage("Channel IDs must be positive and unique across pools")
			}
			index.Channels[id] = p
		}
		for _, m := range p.Models {
			if m == "" || strings.TrimSpace(m) != m || len(m) > 256 || index.Models[m] != nil {
				return nil, common.NewMessage("Each model must belong to exactly one concurrency pool")
			}
			index.Models[m] = p
		}
	}
	index.List = list
	return index, nil
}

func UpdatePools(value string) error {
	index, err := ParsePools(value)
	if err == nil {
		pools.Store(index)
	}
	return err
}

// A disabled channel override falls back to the model policy. Shadow is
// an active override: never acquire two leases for the same attempt.
func PoolFor(model string, channel int) *ConcurrencyPool {
	index := pools.Load()
	if index == nil {
		return nil
	}
	if p := index.Channels[channel]; p != nil && p.Mode != "off" {
		return p
	}
	return index.Models[model]
}

// CurrentPools returns the immutable policy snapshot.
func CurrentPools() []ConcurrencyPool {
	if p := pools.Load(); p != nil {
		return p.List
	}
	return nil
}
