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

// FsClient wraps a MorzeFsClient handle.
// All methods (including Close and operations on derived AppendHandles and
// ReadHandles) are serialized by mu because libmorze_ffi handles are not thread-safe.
type FsClient struct {
	mu  sync.Mutex
	ptr *C.MorzeFsClient
}

func newFsClient(ptr *C.MorzeFsClient) *FsClient {
	c := &FsClient{ptr: ptr}
	runtime.SetFinalizer(c, func(x *FsClient) { _ = x.Close() })
	return c
}

// OpenAnchor creates an FsClient from a cnode anchor JSON file path.
func OpenAnchor(anchorPath string) (*FsClient, error) {
	cpath := C.CString(anchorPath)
	defer C.free(unsafe.Pointer(cpath))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_fs_open_anchor(cpath)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return newFsClient(ptr), nil
}

// OpenPeers creates an FsClient from a comma-separated list of cnode peer addresses.
func OpenPeers(peersCSV string) (*FsClient, error) {
	cpeers := C.CString(peersCSV)
	defer C.free(unsafe.Pointer(cpeers))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_fs_open_peers(cpeers)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return newFsClient(ptr), nil
}

// Close releases the underlying MorzeFsClient handle. Safe to call multiple times.
func (c *FsClient) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ptr == nil {
		return nil
	}
	runtime.SetFinalizer(c, nil)
	C.morze_fs_close(c.ptr)
	c.ptr = nil
	return nil
}

func (c *FsClient) checkOpenLocked() error {
	if c.ptr == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	return nil
}

// InitRoot initializes the root directory inode using metaPoolID.
func (c *FsClient) InitRoot(metaPoolID uint32) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_init_root(c.ptr, C.uint32_t(metaPoolID)))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Mkdir creates a directory at path and returns its inode ID.
func (c *FsClient) Mkdir(path string) (uint64, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var inode C.uint64_t
	rc := int32(C.morze_fs_mkdir(c.ptr, cpath, &inode))
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(inode), nil
}

// Create creates a regular file at path and returns its inode ID.
func (c *FsClient) Create(path string) (uint64, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var inode C.uint64_t
	rc := int32(C.morze_fs_create(c.ptr, cpath, &inode))
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(inode), nil
}

// Unlink removes a file at path.
func (c *FsClient) Unlink(path string) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_unlink(c.ptr, cpath))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Rmdir removes an empty directory at path.
func (c *FsClient) Rmdir(path string) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_rmdir(c.ptr, cpath))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Rename renames src to dst.
func (c *FsClient) Rename(src, dst string) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	csrc := C.CString(src)
	defer C.free(unsafe.Pointer(csrc))
	cdst := C.CString(dst)
	defer C.free(unsafe.Pointer(cdst))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_rename(c.ptr, csrc, cdst))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Stat returns metadata for path.
func (c *FsClient) Stat(path string) (Stat, error) {
	if c == nil {
		return Stat{}, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return Stat{}, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var cs C.MorzeStat
	rc := int32(C.morze_fs_stat(c.ptr, cpath, &cs))
	runtime.KeepAlive(c)
	if rc != OK {
		return Stat{}, lastError(rc)
	}
	return statFromC(cs), nil
}

// Readdir lists entries in the directory at path.
func (c *FsClient) Readdir(path string) ([]DirEntry, error) {
	if c == nil {
		return nil, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var out C.MorzeBytes
	rc := int32(C.morze_fs_readdir_json(c.ptr, cpath, &out))
	runtime.KeepAlive(c)
	if rc != OK {
		return nil, lastError(rc)
	}
	raw, err := takeBytes(out)
	if err != nil {
		return nil, err
	}
	return decodeDirEntries(raw)
}

// WriteAppend appends data to the file at path and returns the new file size.
func (c *FsClient) WriteAppend(path string, data []byte) (uint64, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outSize C.uint64_t
	rc := int32(C.morze_fs_write_append(c.ptr, cpath, bytePtr(data), C.size_t(len(data)), &outSize))
	runtime.KeepAlive(data)
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outSize), nil
}

// ReadFile reads the full contents of the file at path.
func (c *FsClient) ReadFile(path string) ([]byte, error) {
	if c == nil {
		return nil, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var out C.MorzeBytes
	rc := int32(C.morze_fs_read_file(c.ptr, cpath, &out))
	runtime.KeepAlive(c)
	if rc != OK {
		return nil, lastError(rc)
	}
	return takeBytes(out)
}

// ReadInto reads the file at path into dst and returns the number of bytes read.
func (c *FsClient) ReadInto(path string, dst []byte) (int, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outLen C.size_t
	rc := int32(C.morze_fs_read_into(c.ptr, cpath, bytePtr(dst), C.size_t(len(dst)), &outLen))
	runtime.KeepAlive(dst)
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outLen), nil
}

// ReadRange reads up to len(dst) bytes from path starting at offset.
func (c *FsClient) ReadRange(path string, offset uint64, dst []byte) (int, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outRead C.size_t
	rc := int32(C.morze_fs_read_range(c.ptr, cpath, C.uint64_t(offset), bytePtr(dst), C.size_t(len(dst)), &outRead))
	runtime.KeepAlive(dst)
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// SealFile seals the open tail chunk of path.
func (c *FsClient) SealFile(path string) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_seal_file(c.ptr, cpath))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// ReconcileOpenTail reconciles the open tail chunk length for path.
func (c *FsClient) ReconcileOpenTail(path string) (uint64, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outSize C.uint64_t
	rc := int32(C.morze_fs_reconcile_open_tail(c.ptr, cpath, &outSize))
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outSize), nil
}

// LockFile acquires an advisory lease lock on path and returns the lease epoch.
func (c *FsClient) LockFile(path string, ownerID, ttlMS uint64) (uint64, error) {
	if c == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outEpoch C.uint64_t
	rc := int32(C.morze_fs_lock_file(c.ptr, cpath, C.uint64_t(ownerID), C.uint64_t(ttlMS), &outEpoch))
	runtime.KeepAlive(c)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outEpoch), nil
}

// UnlockFile releases the fenced advisory lease lock on path owned by (ownerID, leaseEpoch).
func (c *FsClient) UnlockFile(path string, ownerID, leaseEpoch uint64) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_unlock_file(c.ptr, cpath, C.uint64_t(ownerID), C.uint64_t(leaseEpoch)))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// EnableRDMA enables RDMA transport for data transfers above thresholdBytes.
func (c *FsClient) EnableRDMA(devName string, gidIndex int32, thresholdBytes int) error {
	if c == nil {
		return &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	if thresholdBytes < 0 {
		return &Error{Code: ErrInvalidArg, Message: "thresholdBytes must be non-negative"}
	}
	cdev := C.CString(devName)
	defer C.free(unsafe.Pointer(cdev))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_fs_enable_rdma(c.ptr, cdev, C.int32_t(gidIndex), C.size_t(thresholdBytes)))
	runtime.KeepAlive(c)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Fsck runs a consistency check across metadata shards.
func (c *FsClient) Fsck() (FsckReport, error) {
	if c == nil {
		return FsckReport{}, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return FsckReport{}, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var cr C.MorzeFsckReport
	rc := int32(C.morze_fs_fsck(c.ptr, &cr))
	runtime.KeepAlive(c)
	if rc != OK {
		return FsckReport{}, lastError(rc)
	}
	return FsckReport{
		ShardsChecked: uint64(cr.shards_checked),
		InodesChecked: uint64(cr.inodes_checked),
		IssueCount:    uint64(cr.issue_count),
	}, nil
}
