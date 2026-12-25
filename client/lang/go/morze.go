// Package morze provides Go CGo bindings over libmorze_ffi.a.
package morze

/*
#cgo CFLAGS: -I../ffi/include
#cgo LDFLAGS: ${SRCDIR}/../../../target/release/libmorze_ffi.a -lisal -lpthread -ldl -lm
#include <stdlib.h>
#include "morze.h"
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"runtime"
	"sync"
	"unsafe"
)

// Status codes matching MORZE_OK and MORZE_ERR_*.
const (
	OK                int32 = C.MORZE_OK
	ErrInvalidArg     int32 = C.MORZE_ERR_INVALID_ARG
	ErrNotFound       int32 = C.MORZE_ERR_NOT_FOUND
	ErrAlreadyExists  int32 = C.MORZE_ERR_ALREADY_EXISTS
	ErrSealed         int32 = C.MORZE_ERR_SEALED
	ErrOffsetMismatch int32 = C.MORZE_ERR_OFFSET_MISMATCH
	ErrTimeout        int32 = C.MORZE_ERR_TIMEOUT
	ErrIO             int32 = C.MORZE_ERR_IO
	ErrInternal       int32 = C.MORZE_ERR_INTERNAL
)

// Append commit modes matching MORZE_COMMIT_*.
const (
	CommitDefault          uint8 = C.MORZE_COMMIT_DEFAULT
	CommitPerFlush         uint8 = C.MORZE_COMMIT_PER_FLUSH
	CommitOnSealOrRollover uint8 = C.MORZE_COMMIT_ON_SEAL_OR_ROLLOVER
)

// Inode kinds matching MORZE_KIND_*.
const (
	KindDir  uint8 = C.MORZE_KIND_DIR
	KindFile uint8 = C.MORZE_KIND_FILE
)

// GPUDirect RDMA modes matching MORZE_GPU_RDMA_*.
const (
	GpuRdmaStrict           uint8 = C.MORZE_GPU_RDMA_STRICT
	GpuRdmaAllowHostStaging uint8 = C.MORZE_GPU_RDMA_ALLOW_HOST_STAGING
)

// RdmaAvailable reports whether libmorze_ffi was built with RDMA support.
func RdmaAvailable() bool {
	return C.morze_rdma_available() != 0
}

// GpuRdmaAvailable reports whether libmorze_ffi supports GPUDirect RDMA.
func GpuRdmaAvailable() bool {
	return C.morze_gpu_rdma_available() != 0
}

// Error wraps a non-OK status code and the thread-local error message from libmorze_ffi.
type Error struct {
	Code    int32
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("morze error %d", e.Code)
	}
	return fmt.Sprintf("morze error %d: %s", e.Code, e.Message)
}

// Stat holds inode metadata returned by FsClient.Stat.
type Stat struct {
	Inode   uint64
	Kind    uint8
	UID     uint32
	GID     uint32
	Mode    uint16
	Size    uint64
	CtimeMS uint64
	MtimeMS uint64
}

// AppendOpts configures FsClient.OpenAppend.
type AppendOpts struct {
	RepN          uint8
	RepW          uint8
	CommitMode    uint8
	MaxChunkBytes uint64
}

// FsckReport summarizes a filesystem consistency check.
type FsckReport struct {
	ShardsChecked uint64
	InodesChecked uint64
	IssueCount    uint64
}

// DirEntry represents a single entry returned by FsClient.Readdir.
type DirEntry struct {
	Name           string
	IsDelegation   bool
	Inode          uint64
	ChildShard     uint64
	ChildRootInode uint64
}

func lastError(code int32) error {
	cmsg := C.morze_last_error()
	msg := ""
	if cmsg != nil {
		msg = C.GoString(cmsg)
	}
	return &Error{Code: code, Message: msg}
}

func bytePtr(b []byte) *C.uint8_t {
	if len(b) == 0 {
		return nil
	}
	return (*C.uint8_t)(unsafe.Pointer(&b[0]))
}

func takeBytes(buf C.MorzeBytes) ([]byte, error) {
	defer C.morze_bytes_free(buf)
	if buf.ptr == nil || buf.len == 0 {
		return []byte{}, nil
	}
	if uint64(buf.len) > math.MaxInt32 {
		return nil, &Error{
			Code:    ErrInternal,
			Message: fmt.Sprintf("buffer length %d exceeds C.int max (%d)", uint64(buf.len), math.MaxInt32),
		}
	}
	return C.GoBytes(unsafe.Pointer(buf.ptr), C.int(buf.len)), nil
}

func decodeDirEntries(raw []byte) ([]DirEntry, error) {
	var tuples [][]json.RawMessage
	if err := json.Unmarshal(raw, &tuples); err != nil {
		return nil, fmt.Errorf("decode readdir json: %w", err)
	}
	entries := make([]DirEntry, 0, len(tuples))
	for _, t := range tuples {
		if len(t) != 2 {
			return nil, fmt.Errorf("invalid readdir tuple length %d", len(t))
		}
		var name string
		if err := json.Unmarshal(t[0], &name); err != nil {
			return nil, fmt.Errorf("decode dir entry name: %w", err)
		}
		var variant struct {
			Inode      *uint64 `json:"Inode"`
			Delegation *struct {
				ChildShard     uint64 `json:"child_shard"`
				ChildRootInode uint64 `json:"child_root_inode"`
			} `json:"Delegation"`
		}
		if err := json.Unmarshal(t[1], &variant); err != nil {
			return nil, fmt.Errorf("decode dir entry %q value: %w", name, err)
		}
		e := DirEntry{Name: name}
		if variant.Inode != nil {
			e.Inode = *variant.Inode
		} else if variant.Delegation != nil {
			e.IsDelegation = true
			e.ChildShard = variant.Delegation.ChildShard
			e.ChildRootInode = variant.Delegation.ChildRootInode
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// FsClient wraps a MorzeFsClient handle.
// All methods (including Close and operations on derived AppendHandles) are
// serialized by mu because libmorze_ffi handles are not thread-safe.
type FsClient struct {
	mu  sync.Mutex
	ptr *C.MorzeFsClient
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
	return &FsClient{ptr: ptr}, nil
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
	return &FsClient{ptr: ptr}, nil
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
	if rc != OK {
		return Stat{}, lastError(rc)
	}
	return Stat{
		Inode:   uint64(cs.inode),
		Kind:    uint8(cs.kind),
		UID:     uint32(cs.uid),
		GID:     uint32(cs.gid),
		Mode:    uint16(cs.mode),
		Size:    uint64(cs.size),
		CtimeMS: uint64(cs.ctime_ms),
		MtimeMS: uint64(cs.mtime_ms),
	}, nil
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
	if rc != OK {
		return nil, lastError(rc)
	}
	return takeBytes(out)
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
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outSize), nil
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
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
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
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outEpoch), nil
}

// UnlockFile releases the advisory lease lock on path owned by ownerID.
func (c *FsClient) UnlockFile(path string, ownerID uint64) error {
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

	rc := int32(C.morze_fs_unlock_file(c.ptr, cpath, C.uint64_t(ownerID)))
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
	if rc != OK {
		return FsckReport{}, lastError(rc)
	}
	return FsckReport{
		ShardsChecked: uint64(cr.shards_checked),
		InodesChecked: uint64(cr.inodes_checked),
		IssueCount:    uint64(cr.issue_count),
	}, nil
}

// OpenAppend opens a streaming append handle for path.
func (c *FsClient) OpenAppend(path string, opts AppendOpts) (*AppendHandle, error) {
	if c == nil {
		return nil, &Error{Code: ErrInvalidArg, Message: "FsClient is closed"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))

	copts := C.MorzeAppendOpts{
		rep_n:           C.uint8_t(opts.RepN),
		rep_w:           C.uint8_t(opts.RepW),
		commit_mode:     C.uint8_t(opts.CommitMode),
		max_chunk_bytes: C.uint64_t(opts.MaxChunkBytes),
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_append_open(c.ptr, cpath, copts)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return &AppendHandle{ptr: ptr, fs: c}, nil
}

// AppendHandle wraps a MorzeAppendHandle and implements io.WriteCloser.
type AppendHandle struct {
	ptr *C.MorzeAppendHandle
	fs  *FsClient
}

var _ io.WriteCloser = (*AppendHandle)(nil)

// Append appends data and returns the resulting file offset.
func (h *AppendHandle) Append(data []byte) (uint64, error) {
	if h == nil || h.fs == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "AppendHandle is closed"}
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "AppendHandle is closed"}
	}
	if err := h.fs.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outOffset C.uint64_t
	rc := int32(C.morze_append_write(h.ptr, h.fs.ptr, bytePtr(data), C.size_t(len(data)), &outOffset))
	runtime.KeepAlive(data)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outOffset), nil
}

// Write implements io.Writer by delegating to Append.
func (h *AppendHandle) Write(p []byte) (int, error) {
	if _, err := h.Append(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// FlushMeta flushes metadata for pending appends and returns the committed offset.
func (h *AppendHandle) FlushMeta() (uint64, error) {
	if h == nil || h.fs == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "AppendHandle is closed"}
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "AppendHandle is closed"}
	}
	if err := h.fs.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outOffset C.uint64_t
	rc := int32(C.morze_append_flush_meta(h.ptr, h.fs.ptr, &outOffset))
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outOffset), nil
}

// Close flushes/seals the append handle and frees its native resources.
// morze_append_close always takes ownership of h.ptr even on error.
func (h *AppendHandle) Close() error {
	if h == nil || h.fs == nil {
		return nil
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return nil
	}
	ptr := h.ptr
	h.ptr = nil
	fsPtr := h.fs.ptr

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outOffset C.uint64_t
	rc := int32(C.morze_append_close(ptr, fsPtr, &outOffset))
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// Free releases the native MorzeAppendHandle without flushing or sealing.
func (h *AppendHandle) Free() {
	if h == nil || h.fs == nil {
		return
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return
	}
	C.morze_append_free(h.ptr)
	h.ptr = nil
}

// ReadHandle wraps a zero-lfsnode-RPC MorzeReadHandle.
type ReadHandle struct {
	ptr *C.MorzeReadHandle
	fs  *FsClient
}

// OpenRead opens a cached read handle for path.
func (c *FsClient) OpenRead(path string) (*ReadHandle, error) {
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

	ptr := C.morze_read_open(c.ptr, cpath)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return &ReadHandle{ptr: ptr, fs: c}, nil
}

// Size returns the cached file size in bytes.
func (h *ReadHandle) Size() uint64 {
	if h == nil || h.fs == nil {
		return 0
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return 0
	}
	return uint64(C.morze_read_size(h.ptr))
}

// ReadAt reads up to len(dst) bytes starting at offset without lfsnode RPCs.
func (h *ReadHandle) ReadAt(dst []byte, offset uint64) (int, error) {
	if h == nil || h.fs == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "ReadHandle is closed"}
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "ReadHandle is closed"}
	}
	if err := h.fs.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outRead C.size_t
	rc := int32(C.morze_read_at(h.ptr, h.fs.ptr, C.uint64_t(offset), bytePtr(dst), C.size_t(len(dst)), &outRead))
	runtime.KeepAlive(dst)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// Close releases the underlying MorzeReadHandle. Safe to call multiple times.
func (h *ReadHandle) Close() error {
	if h == nil || h.fs == nil {
		return nil
	}
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.ptr == nil {
		return nil
	}
	C.morze_read_close(h.ptr)
	h.ptr = nil
	return nil
}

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
	return &FsPool{ptr: ptr}, nil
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
	if rc != OK {
		return Stat{}, lastError(rc)
	}
	return Stat{
		Inode:   uint64(cs.inode),
		Kind:    uint8(cs.kind),
		UID:     uint32(cs.uid),
		GID:     uint32(cs.gid),
		Mode:    uint16(cs.mode),
		Size:    uint64(cs.size),
		CtimeMS: uint64(cs.ctime_ms),
		MtimeMS: uint64(cs.mtime_ms),
	}, nil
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
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// SnodeClient wraps a raw MorzeSnodeClient handle.
// All methods (including Close) are serialized by mu because libmorze_ffi
// handles are not thread-safe.
type SnodeClient struct {
	mu  sync.Mutex
	ptr *C.MorzeSnodeClient
}

// OpenAnchor creates a raw SnodeClient from a cnode anchor JSON file path.
func OpenSnodeAnchor(anchorPath string) (*SnodeClient, error) {
	cpath := C.CString(anchorPath)
	defer C.free(unsafe.Pointer(cpath))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_snode_open_anchor(cpath)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return &SnodeClient{ptr: ptr}, nil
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
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// GpuFsClient wraps a MorzeGpuFsClient handle for GPUDirect RDMA transfers.
// All methods (including Close) are serialized by mu because libmorze_ffi
// handles are not thread-safe.
type GpuFsClient struct {
	mu  sync.Mutex
	ptr *C.MorzeGpuFsClient
}

// OpenGpuFs creates a GpuFsClient from an anchor JSON string.
// If rdmaDev is empty, NULL is passed to morze_gpu_fs_open.
func OpenGpuFs(anchorJSON, rdmaDev string, gpuMode uint8) (*GpuFsClient, error) {
	canchor := C.CString(anchorJSON)
	defer C.free(unsafe.Pointer(canchor))

	var cdev *C.char
	if rdmaDev != "" {
		cdev = C.CString(rdmaDev)
		defer C.free(unsafe.Pointer(cdev))
	}

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_gpu_fs_open(canchor, cdev, C.uint8_t(gpuMode))
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	return &GpuFsClient{ptr: ptr}, nil
}

func (g *GpuFsClient) checkOpenLocked() error {
	if g.ptr == nil {
		return &Error{Code: ErrInvalidArg, Message: "GpuFsClient is closed"}
	}
	return nil
}

// Close releases the underlying MorzeGpuFsClient handle. Safe to call multiple times.
func (g *GpuFsClient) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ptr == nil {
		return nil
	}
	C.morze_gpu_fs_free(g.ptr)
	g.ptr = nil
	return nil
}

// ReadIntoPtr reads up to length bytes from path at offset into gpuDevPtr.
func (g *GpuFsClient) ReadIntoPtr(path string, offset uint64, length int, gpuDevPtr, cudaStream unsafe.Pointer) (int, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuFsClient is closed"}
	}
	if length < 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))

	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outRead C.size_t
	rc := int32(C.morze_gpu_fs_read_into_ptr(
		g.ptr,
		cpath,
		C.uint64_t(offset),
		C.size_t(length),
		gpuDevPtr,
		cudaStream,
		&outRead,
	))
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// WriteFromPtr writes length bytes from gpuDevPtr to path.
func (g *GpuFsClient) WriteFromPtr(path string, gpuDevPtr unsafe.Pointer, length int, cudaStream unsafe.Pointer) error {
	if g == nil {
		return &Error{Code: ErrInvalidArg, Message: "GpuFsClient is closed"}
	}
	if length < 0 {
		return &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))

	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	rc := int32(C.morze_gpu_fs_write_from_ptr(
		g.ptr,
		cpath,
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
	))
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// AppendFromPtr appends length bytes from gpuDevPtr to path and returns the new file size.
func (g *GpuFsClient) AppendFromPtr(path string, gpuDevPtr unsafe.Pointer, length int, cudaStream unsafe.Pointer) (uint64, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuFsClient is closed"}
	}
	if length < 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))

	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var outNewSize C.uint64_t
	rc := int32(C.morze_gpu_fs_append_from_ptr(
		g.ptr,
		cpath,
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
		&outNewSize,
	))
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outNewSize), nil
}
