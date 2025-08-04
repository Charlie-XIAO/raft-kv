package lock

import (
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/kvtest"
)

// A lock structure.
type Lock struct {
	ck  kvtest.IKVClerk // Clerk that supports Put and Get
	key string          // Lock key
	id  string          // Unique identifier for the lock holder
}

// Empty identifier.
//
// The key of a lock corresponds to the identifier of the lock holder. An empty
// identifier means that the lock is not held by anyone, i.e., the lock is free.
const EMPTY_ID = ""

// Create a lock layered  on top of the clerk.
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	return &Lock{ck: ck, key: l, id: kvtest.RandValue(8)}
}

// Acquire the lock.
//
// It keeps trying forever until the lock is acquired.
func (lk *Lock) Acquire() {
	for {
		id, ver, err := lk.ck.Get(lk.key)

		// The lock is already held by the caller; this can happen when the put
		// operation gave rpc.ErrMaybe, in which case we were uncertain whether
		// the acquisition was successful or not and retried to make sure
		if id == lk.id {
			return
		}

		// The following cases mean that the lock can be acquired:
		// - The lock key does not exist (so it is free)
		// - The lock is free
		// Then if we successfully acquired the lock (by putting our identifier
		// in the lock key) we can return, otherwise we retry
		if (err == rpc.ErrNoKey || id == EMPTY_ID || id == lk.id) && lk.ck.Put(lk.key, lk.id, ver) == rpc.OK {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Release the lock.
//
// It keeps trying forever until the lock is released.
func (lk *Lock) Release() {
	for {
		id, ver, err := lk.ck.Get(lk.key)

		// In the following cases we can return:
		// - The lock key does not exist (so we are not holding the lock)
		// - The lock is held by someone else
		// - The lock is held by us and we successfully released it (by putting
		//   the empty identifier in the lock key)
		// If none of these hold we retry
		if err != rpc.OK || id != lk.id || lk.ck.Put(lk.key, EMPTY_ID, ver) == rpc.OK {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
