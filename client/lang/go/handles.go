package morze

/*
#include <stdlib.h>
#include "morze.h"
*/
import "C"

import (
	"io"
	"runtime"
	"unsafe"
)

// AppendHandle wraps a MorzeAppendHandle and implements io.WriteCloser.
type AppendHandle struct {
	ptr *C.MorzeAppendHandle
	fs  *FsClient
}

var _ io.WriteCloser = (*AppendHandle)(nil)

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
	runtime.KeepAlive(c)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	h := &AppendHandle{ptr: ptr, fs: c}
	runtime.SetFinalizer(h, func(x *AppendHandle) { _ = x.Close() })
	return h, nil
}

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
	runtime.KeepAlive(h)
	runtime.KeepAlive(h.fs)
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
	runtime.KeepAlive(h)
	runtime.KeepAlive(h.fs)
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
	runtime.SetFinalizer(h, nil)
	ptr := h.ptr
	h.ptr = nil
	fsPtr := h.fs.ptr
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outOffset C.uint64_t
	rc := int32(C.morze_append_close(ptr, fsPtr, &outOffset))
	runtime.KeepAlive(h.fs)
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
	runtime.SetFinalizer(h, nil)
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
	runtime.KeepAlive(c)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	h := &ReadHandle{ptr: ptr, fs: c}
	runtime.SetFinalizer(h, func(x *ReadHandle) { _ = x.Close() })
	return h, nil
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
	sz := uint64(C.morze_read_size(h.ptr))
	runtime.KeepAlive(h)
	return sz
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
	runtime.KeepAlive(h)
	runtime.KeepAlive(h.fs)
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
	runtime.SetFinalizer(h, nil)
	C.morze_read_close(h.ptr)
	h.ptr = nil
	return nil
}
