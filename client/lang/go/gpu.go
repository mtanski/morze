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

// GpuSnodeClient wraps a MorzeGpuSnodeClient handle for GPUDirect RDMA chunk transfers.
// All methods (including Close) are serialized by mu because libmorze_ffi
// handles are not thread-safe.
//
// IMPORTANT: Callers passing raw CUDA device pointers to GetIntoPtr,
// GetRangeIntoPtr, PutFromPtr, or AppendFromPtr must call EvictPtr(devPtr)
// before freeing that CUDA allocation so cached RDMA memory regions are
// deregistered before the virtual address can be reused.
type GpuSnodeClient struct {
	mu  sync.Mutex
	ptr *C.MorzeGpuSnodeClient
}

// OpenGpuSnode creates a GpuSnodeClient from an anchor JSON string.
// If rdmaDev is empty, NULL is passed to morze_gpu_snode_open.
func OpenGpuSnode(anchorJSON, rdmaDev string, gpuMode uint8, allowPeermem bool) (*GpuSnodeClient, error) {
	canchor := C.CString(anchorJSON)
	defer C.free(unsafe.Pointer(canchor))

	var cdev *C.char
	if rdmaDev != "" {
		cdev = C.CString(rdmaDev)
		defer C.free(unsafe.Pointer(cdev))
	}

	var peermem C.uint8_t
	if allowPeermem {
		peermem = 1
	}

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_gpu_snode_open(canchor, cdev, C.uint8_t(gpuMode), peermem)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	g := &GpuSnodeClient{ptr: ptr}
	runtime.SetFinalizer(g, func(x *GpuSnodeClient) { _ = x.Close() })
	return g, nil
}

func (g *GpuSnodeClient) checkOpenLocked() error {
	if g.ptr == nil {
		return &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	return nil
}

// Close releases the underlying MorzeGpuSnodeClient handle. Safe to call multiple times.
func (g *GpuSnodeClient) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ptr == nil {
		return nil
	}
	runtime.SetFinalizer(g, nil)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_gpu_snode_close(g.ptr))
	g.ptr = nil
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// GetIntoPtr reads a replicated chunk into gpuDevPtr.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
func (g *GpuSnodeClient) GetIntoPtr(
	poolID uint32,
	chunkLo, chunkHi uint64,
	repN, repW uint8,
	gpuDevPtr unsafe.Pointer,
	length int,
	cudaStream unsafe.Pointer,
) (int, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	if length < 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outRead C.size_t
	rc := int32(C.morze_gpu_snode_get_into_ptr(
		g.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint8_t(repN),
		C.uint8_t(repW),
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
		&outRead,
	))
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// GetRangeIntoPtr reads a byte range of a replicated chunk into gpuDevPtr.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
func (g *GpuSnodeClient) GetRangeIntoPtr(
	poolID uint32,
	chunkLo, chunkHi, offset uint64,
	reqLen uint32,
	repN, repW uint8,
	gpuDevPtr unsafe.Pointer,
	length int,
	cudaStream unsafe.Pointer,
) (int, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	if length < 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outRead C.size_t
	rc := int32(C.morze_gpu_snode_get_range_into_ptr(
		g.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint64_t(offset),
		C.uint32_t(reqLen),
		C.uint8_t(repN),
		C.uint8_t(repW),
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
		&outRead,
	))
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// PutFromPtr writes length bytes from gpuDevPtr to a replicated chunk.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
func (g *GpuSnodeClient) PutFromPtr(
	poolID uint32,
	chunkLo, chunkHi uint64,
	repN, repW uint8,
	gpuDevPtr unsafe.Pointer,
	length int,
	cudaStream unsafe.Pointer,
) error {
	if g == nil {
		return &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	if length < 0 {
		return &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_gpu_snode_put_from_ptr(
		g.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint8_t(repN),
		C.uint8_t(repW),
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
	))
	runtime.KeepAlive(g)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// AppendFromPtr appends length bytes from gpuDevPtr to a replicated chunk and returns the new length.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
func (g *GpuSnodeClient) AppendFromPtr(
	poolID uint32,
	chunkLo, chunkHi, offset uint64,
	repN, repW uint8,
	gpuDevPtr unsafe.Pointer,
	length int,
	cudaStream unsafe.Pointer,
) (uint64, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	if length < 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "length must be non-negative"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outNewLen C.uint64_t
	rc := int32(C.morze_gpu_snode_append_from_ptr(
		g.ptr,
		C.uint32_t(poolID),
		C.uint64_t(chunkLo),
		C.uint64_t(chunkHi),
		C.uint64_t(offset),
		C.uint8_t(repN),
		C.uint8_t(repW),
		gpuDevPtr,
		C.size_t(length),
		cudaStream,
		&outNewLen,
	))
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outNewLen), nil
}

// EvictPtr evicts and deregisters all idle cached GPU MRs matching devPtr.
func (g *GpuSnodeClient) EvictPtr(devPtr uint64) (int, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuSnodeClient is closed"}
	}
	if devPtr == 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "devPtr must be non-zero"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outEvicted C.size_t
	rc := int32(C.morze_gpu_snode_evict_ptr(g.ptr, C.uint64_t(devPtr), &outEvicted))
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outEvicted), nil
}

// GpuFsClient wraps a MorzeGpuFsClient handle for GPUDirect RDMA transfers.
// All methods (including Close) are serialized by mu because libmorze_ffi
// handles are not thread-safe.
//
// IMPORTANT: Callers passing raw CUDA device pointers to ReadIntoPtr,
// WriteFromPtr, or AppendFromPtr must call EvictPtr(devPtr) before freeing
// that CUDA allocation so cached RDMA memory regions are deregistered before
// the virtual address can be reused.
type GpuFsClient struct {
	mu  sync.Mutex
	ptr *C.MorzeGpuFsClient
}

// OpenGpuFs creates a GpuFsClient from an anchor JSON string.
// If rdmaDev is empty, NULL is passed to morze_gpu_fs_open.
func OpenGpuFs(anchorJSON, rdmaDev string, gpuMode uint8, allowPeermem bool) (*GpuFsClient, error) {
	canchor := C.CString(anchorJSON)
	defer C.free(unsafe.Pointer(canchor))

	var cdev *C.char
	if rdmaDev != "" {
		cdev = C.CString(rdmaDev)
		defer C.free(unsafe.Pointer(cdev))
	}

	var peermem C.uint8_t
	if allowPeermem {
		peermem = 1
	}

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ptr := C.morze_gpu_fs_open(canchor, cdev, C.uint8_t(gpuMode), peermem)
	if ptr == nil {
		return nil, lastError(ErrInternal)
	}
	g := &GpuFsClient{ptr: ptr}
	runtime.SetFinalizer(g, func(x *GpuFsClient) { _ = x.Close() })
	return g, nil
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
	runtime.SetFinalizer(g, nil)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	rc := int32(C.morze_gpu_fs_close(g.ptr))
	g.ptr = nil
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// ReadIntoPtr reads up to length bytes from path at offset into gpuDevPtr.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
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
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outRead), nil
}

// WriteFromPtr appends length bytes from gpuDevPtr to path (matches
// morze-gpu-rdma semantics; does not truncate or overwrite).
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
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
	runtime.KeepAlive(g)
	if rc != OK {
		return lastError(rc)
	}
	return nil
}

// AppendFromPtr appends length bytes from gpuDevPtr to path and returns the new file size.
// Call EvictPtr(uint64(uintptr(gpuDevPtr))) before freeing gpuDevPtr.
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
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return uint64(outNewSize), nil
}

// EvictPtr evicts and deregisters all idle cached GPU MRs matching devPtr.
func (g *GpuFsClient) EvictPtr(devPtr uint64) (int, error) {
	if g == nil {
		return 0, &Error{Code: ErrInvalidArg, Message: "GpuFsClient is closed"}
	}
	if devPtr == 0 {
		return 0, &Error{Code: ErrInvalidArg, Message: "devPtr must be non-zero"}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkOpenLocked(); err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var outEvicted C.size_t
	rc := int32(C.morze_gpu_fs_evict_ptr(g.ptr, C.uint64_t(devPtr), &outEvicted))
	runtime.KeepAlive(g)
	if rc != OK {
		return 0, lastError(rc)
	}
	return int(outEvicted), nil
}
