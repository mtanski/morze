package morze

/*
#include <stdlib.h>
#include "morze.h"
*/
import "C"

import (
	"runtime"
	"sync"
	"unsafe"
)

// SnodeClient wraps a raw MorzeSnodeClient handle.
// All methods (including Close) are serialized by mu because libmorze_ffi
// handles are not thread-safe.
type SnodeClient struct {
	mu  sync.Mutex
	ptr *C.MorzeSnodeClient
}

// OpenSnodeAnchor creates a raw SnodeClient from a cnode anchor JSON file path.
func OpenSnodeAnchor(anchorPath string) (*SnodeClient, error) {
	cpath := C.CString(anchorPath)
	defer C.free(unsafe.Pointer(cpath))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_snode_open_anchor(cpath)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	sc := &SnodeClient{ptr: ptr}
	runtime.SetFinalizer(sc, func(x *SnodeClient) { _ = x.Close() })
	return sc, nil
}

// Close releases the underlying MorzeSnodeClient handle. Safe to call multiple times.
func (sc *SnodeClient) Close() error {
	if sc == nil {
		return nil
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.ptr == nil {
		return nil
	}
	runtime.SetFinalizer(sc, nil)
	C.morze_snode_close(sc.ptr)
	sc.ptr = nil
	return nil
}

func (sc *SnodeClient) checkOpenLocked() error {
	if sc.ptr == nil {
		return &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	return nil
}

// Put writes a replicated chunk directly to snodes.
func (sc *SnodeClient) Put(poolID uint32, chunkLo, chunkHi uint64, data []byte, repN, repW uint8) error {
	if sc == nil {
		return &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	rc := int32(C.morze_snode_put(
		sc.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		bytePtr(data),
		C.size_t(len(data)),
		C.uint8_t(repN),
		C.uint8_t(repW),
	))
	runtime.KeepAlive(data)
	runtime.KeepAlive(sc)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Get reads a replicated chunk directly from snodes.
func (sc *SnodeClient) Get(poolID uint32, chunkLo, chunkHi uint64, repN, repW uint8) ([]byte, error) {
	if sc == nil {
		return nil, &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var out C.MorzeBytes
	rc := int32(C.morze_snode_get(
		sc.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint8_t(repN),
		C.uint8_t(repW),
		&out,
	))
	runtime.KeepAlive(sc)
	if rc != OK {
		return nil, lastError(rc)
	}
	return takeBytes(out)
}

// Append appends data to a replicated chunk at offset and returns the new length.
func (sc *SnodeClient) Append(poolID uint32, chunkLo, chunkHi, offset uint64, data []byte, repN, repW uint8) (uint64, error) {
	if sc == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var newLen C.uint64_t
	rc := int32(C.morze_snode_append(
		sc.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint64_t(offset),
		bytePtr(data),
		C.size_t(len(data)),
		C.uint8_t(repN),
		C.uint8_t(repW),
		&newLen,
	))
	runtime.KeepAlive(data)
	runtime.KeepAlive(sc)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(newLen), nil
}

// Seal seals a replicated chunk and returns its final length.
func (sc *SnodeClient) Seal(poolID uint32, chunkLo, chunkHi uint64, repN, repW uint8) (uint64, error) {
	if sc == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var finalLen C.uint64_t
	rc := int32(C.morze_snode_seal(
		sc.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint8_t(repN),
		C.uint8_t(repW),
		&finalLen,
	))
	runtime.KeepAlive(sc)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(finalLen), nil
}

// Delete deletes a replicated chunk from snodes.
func (sc *SnodeClient) Delete(poolID uint32, chunkLo, chunkHi uint64, repN, repW uint8) error {
	if sc == nil {
		return &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	rc := int32(C.morze_snode_delete(
		sc.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint8_t(repN),
		C.uint8_t(repW),
	))
	runtime.KeepAlive(sc)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// EnableRDMA enables RDMA transport for chunk transfers above thresholdBytes.
func (sc *SnodeClient) EnableRDMA(devName string, gidIndex int32, thresholdBytes int) error {
	if sc == nil {
		return &Error{Code: ErrInvalidArg, Message: "SnodeClient is closed"}
	}
	if thresholdBytes < 0 {
		return &Error{Code: ErrInvalidArg, Message: "thresholdBytes must be non-negative"}
	}
	cdev := C.CString(devName)
	defer C.free(unsafe.Pointer(cdev))

	sc.mu.Lock()
	defer sc.mu.Unlock()
	if err := sc.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	rc := int32(C.morze_snode_enable_rdma(sc.ptr, cdev, C.int32_t(gidIndex), C.size_t(thresholdBytes)))
	runtime.KeepAlive(sc)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}
