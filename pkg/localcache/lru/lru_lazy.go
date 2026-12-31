// Copyright © 2024 OpenIM. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lru

import (
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
)

type lazyLruItem[V any] struct {
	lock    sync.Mutex
	expires int64
	err     error
	value   V
}

func NewLazyLRU[K comparable, V any](size int, successTTL, failedTTL time.Duration, target Target, onEvict EvictCallback[K, V]) *LazyLRU[K, V] {
	var cb simplelru.EvictCallback[K, *lazyLruItem[V]]
	if onEvict != nil {
		cb = func(key K, item *lazyLruItem[V]) {
			// Get holds the lock while it loads the value. There is no value yet then, and waiting would block the cache.
			var value V
			if item.lock.TryLock() {
				value = item.value
				item.lock.Unlock()
			}
			onEvict(key, value)
		}
	}
	core, err := simplelru.NewLRU[K, *lazyLruItem[V]](size, cb)
	if err != nil {
		panic(err)
	}
	return &LazyLRU[K, V]{
		core:       core,
		successTTL: successTTL,
		failedTTL:  failedTTL,
		target:     target,
	}
}

type LazyLRU[K comparable, V any] struct {
	lock       sync.Mutex
	core       *simplelru.LRU[K, *lazyLruItem[V]]
	successTTL time.Duration
	failedTTL  time.Duration
	target     Target
}

func (x *LazyLRU[K, V]) Get(key K, fetch func() (V, error)) (V, error) {
	x.lock.Lock()
	v, ok := x.core.Get(key)
	if ok {
		x.lock.Unlock()
		v.lock.Lock()
		expires, value, err := v.expires, v.value, v.err
		if expires != 0 && expires > time.Now().UnixMilli() {
			v.lock.Unlock()
			x.target.IncrGetHit()
			return value, err
		}
	} else {
		v = &lazyLruItem[V]{}
		x.core.Add(key, v)
		v.lock.Lock()
		x.lock.Unlock()
	}
	defer v.lock.Unlock()
	if v.expires > time.Now().UnixMilli() {
		return v.value, v.err
	}
	v.value, v.err = fetch()
	if e, ok := v.err.(*notCachedError); ok {
		v.expires = 0
		x.target.IncrGetFailed()
		return v.value, e.err
	}
	if v.err == nil {
		v.expires = time.Now().Add(x.successTTL).UnixMilli()
		x.target.IncrGetSuccess()
	} else {
		v.expires = time.Now().Add(x.failedTTL).UnixMilli()
		x.target.IncrGetFailed()
	}
	return v.value, v.err
}

func (x *LazyLRU[K, V]) GetBatch(keys []K, fetch func(keys []K) (map[K]V, error)) (map[K]V, error) {
	var (
		err  error
		once sync.Once
	)

	res := make(map[K]V)
	queries := make([]K, 0, len(keys))
	// The items that will take the loaded values. Set, SetHas and Del replace or remove the item of a key, which shows
	// that the value was changed during the load.
	type loadingItem struct {
		item    *lazyLruItem[V]
		expires int64
	}
	loading := make(map[K]loadingItem)

	for _, key := range keys {
		x.lock.Lock()
		v, ok := x.core.Get(key)
		if !ok {
			v = &lazyLruItem[V]{}
			x.core.Add(key, v)
		}
		x.lock.Unlock()
		var expires int64
		if ok {
			var (
				value V
				err1  error
			)
			v.lock.Lock()
			expires, value, err1 = v.expires, v.value, v.err
			v.lock.Unlock()
			if expires != 0 && expires > time.Now().UnixMilli() {
				x.target.IncrGetHit()
				res[key] = value
				if err1 != nil {
					once.Do(func() {
						err = err1
					})
				}
				continue
			}
		}
		loading[key] = loadingItem{item: v, expires: expires}
		queries = append(queries, key)
	}

	if len(queries) == 0 {
		return res, err
	}

	values, fetchErr := fetch(queries)
	if fetchErr != nil {
		once.Do(func() {
			err = fetchErr
		})
	}

	for key, val := range values {
		var expires int64
		if err == nil {
			expires = time.Now().Add(x.successTTL).UnixMilli()
			x.target.IncrGetSuccess()
		} else {
			expires = time.Now().Add(x.failedTTL).UnixMilli()
			x.target.IncrGetFailed()
		}
		res[key] = val

		q := loading[key]
		x.lock.Lock()
		current, ok := x.core.Peek(key)
		x.lock.Unlock()
		if !ok || current != q.item {
			continue // changed during the load
		}
		current.lock.Lock()
		if current.expires == q.expires { // otherwise Get has loaded it meanwhile
			current.value, current.err, current.expires = val, nil, expires
		}
		current.lock.Unlock()
	}

	return res, err
}

//func (x *LazyLRU[K, V]) Has(key K) bool {
//	x.lock.Lock()
//	defer x.lock.Unlock()
//	return x.core.Contains(key)
//}

func (x *LazyLRU[K, V]) Set(key K, value V) {
	x.lock.Lock()
	defer x.lock.Unlock()
	x.core.Add(key, &lazyLruItem[V]{value: value, expires: time.Now().Add(x.successTTL).UnixMilli()})
}

func (x *LazyLRU[K, V]) SetHas(key K, value V) bool {
	x.lock.Lock()
	defer x.lock.Unlock()
	if x.core.Contains(key) {
		x.core.Add(key, &lazyLruItem[V]{value: value, expires: time.Now().Add(x.successTTL).UnixMilli()})
		return true
	}
	return false
}

func (x *LazyLRU[K, V]) Del(key K) bool {
	x.lock.Lock()
	ok := x.core.Remove(key)
	x.lock.Unlock()
	if ok {
		x.target.IncrDelHit()
	} else {
		x.target.IncrDelNotFound()
	}
	return ok
}

func (x *LazyLRU[K, V]) Stop() {

}
