package lock

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"time"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk

	lockname string
	clientID string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{
		ck:       ck,
		lockname: lockname,
		clientID: kvtest.RandValue(8),
	}

	return lk
}

func (lk *Lock) Acquire() {
	for {
		value, version, err := lk.ck.Get(lk.lockname)
		if err == rpc.OK && value == lk.clientID {
			return
		}

		if err == rpc.ErrNoKey {
			if lk.ck.Put(lk.lockname, lk.clientID, 0) == rpc.OK {
				return
			}
		} else if err == rpc.OK && value == "" {
			if lk.ck.Put(lk.lockname, lk.clientID, version) == rpc.OK {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	for {
		value, version, err := lk.ck.Get(lk.lockname)
		if err != rpc.OK || value != lk.clientID {
			return
		}

		if lk.ck.Put(lk.lockname, "", version) == rpc.OK {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}
}
