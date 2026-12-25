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

// FsPool wraps a thread-safe MorzeFsPool handle.
// Operations hold a read lock so they can run concurrently while Close holds a write lock.
type FsPool struct {
	mu  sync.RWMutex
	ptr *C.MorzeFsPool
}

// OpenPool opens a thread-safe filesystem client pool from an anchor JSON path.
func OpenPool(anchorPath string, maxClients int) (*FsPool, error) {
	if maxClients < 0 {
		return nil, &Error{Code: ErrInvalidArg, Message: "maxClients must be non-negative"}
	}
	cpath := C.CString(anchorPath)
	defer C.free(unsafe.Pointer(cpath))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var ptr *C.MorzeFsPool
	rc := int32(C.morze_pool_open(cpath, C.size_t(maxClients), &ptr))
	if rc != OK {
		return nil, lastError(rc)
	}
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	p := &FsPool{ptr: ptr}
	runtime.SetFinalizer(p, func(x *FsPool) { _ = x.Close() })
	return p, nil
}

func (p *FsPool) checkOpenRLocked() error {
	if p.ptr == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	return nil
}

// Close releases the underlying MorzeFsPool handle. Safe to call multiple times.
func (p *FsPool) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ptr == nil {
		return nil
	}
	runtime.SetFinalizer(p, nil)
	C.morze_pool_close(p.ptr)
	p.ptr = nil
	return nil
}

// ReadRange reads up to len(dst) bytes from path starting at offset.
func (p *FsPool) ReadRange(path string, offset uint64, dst []byte) (int, error) {
	if p == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outRead C.size_t
	rc := int32(C.morze_pool_read_range(p.ptr, cpath, C.uint64_t(offset), bytePtr(dst), C.size_t(len(dst)), &outRead))
	runtime.KeepAlive(dst)
	runtime.KeepAlive(p)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// PutFile writes data to path using the pool.
func (p *FsPool) PutFile(path string, data []byte) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_put_file(p.ptr, cpath, bytePtr(data), C.size_t(len(data))))
	runtime.KeepAlive(data)
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// PutFileEC writes an erasure-coded file to path using the pool.
func (p *FsPool) PutFileEC(path string, data []byte, k, m uint8, stripeUnit uint32) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_put_file_ec(
		p.ptr,
		cpath,
		bytePtr(data),
		C.size_t(len(data)),
		C.uint8_t(k),
		C.uint8_t(m),
		C.uint32_t(stripeUnit),
	))
	runtime.KeepAlive(data)
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// PutFileULRC writes a ULRC-protected file to path using the pool.
func (p *FsPool) PutFileULRC(path string, data []byte, k, l, g uint8, stripeUnit uint32) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_put_file_ulrc(
		p.ptr,
		cpath,
		bytePtr(data),
		C.size_t(len(data)),
		C.uint8_t(k),
		C.uint8_t(l),
		C.uint8_t(g),
		C.uint32_t(stripeUnit),
	))
	runtime.KeepAlive(data)
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// MkdirP creates path and any missing parent directories.
func (p *FsPool) MkdirP(path string) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_mkdir_p(p.ptr, cpath))
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Unlink removes the file at path.
func (p *FsPool) Unlink(path string) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_unlink(p.ptr, cpath))
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Rename renames src to dst.
func (p *FsPool) Rename(src, dst string) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	csrc := C.CString(src)
	defer C.free(unsafe.Pointer(csrc))
	cdst := C.CString(dst)
	defer C.free(unsafe.Pointer(cdst))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_rename(p.ptr, csrc, cdst))
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Stat returns metadata for path.
func (p *FsPool) Stat(path string) (Stat, error) {
	if p == nil {
		return Stat{}, &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return Stat{}, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var cs C.MorzeStat
	rc := int32(C.morze_pool_stat(p.ptr, cpath, &cs))
	runtime.KeepAlive(p)
	if rc != OK {
		return Stat{}, lastError(rc)
	}
	return statFromC(cs), nil
}

// Readdir lists entries in the directory at path.
func (p *FsPool) Readdir(path string) ([]DirEntry, error) {
	if p == nil {
		return nil, &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var out C.MorzeBytes
	rc := int32(C.morze_pool_readdir(p.ptr, cpath, &out))
	runtime.KeepAlive(p)
	if rc != OK {
		return nil, lastError(rc)
	}
	raw, err := takeBytes(out)
	if err != nil {
		return nil, err
	}
	return decodeDirEntries(raw)
}

// ReencodeFile re-encodes an existing file using erasure coding parameters (k, m, stripeUnit).
func (p *FsPool) ReencodeFile(path string, k, m uint8, stripeUnit uint32) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_reencode_file(p.ptr, cpath, C.uint8_t(k), C.uint8_t(m), C.uint32_t(stripeUnit)))
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// ReencodeFileULRC re-encodes an existing file using ULRC parameters (k, l, g, stripeUnit).
func (p *FsPool) ReencodeFileULRC(path string, k, l, g uint8, stripeUnit uint32) error {
	if p == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsPool is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.checkOpenRLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_pool_reencode_file_ulrc(p.ptr, cpath, C.uint8_t(k), C.uint8_t(l), C.uint8_t(g), C.uint32_t(stripeUnit)))
	runtime.KeepAlive(p)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}
