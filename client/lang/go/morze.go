// Package morze provides Go CGo bindings over libmorze_ffi.a.
package morze

/*
#include <stdlib.h>
#include "morze.h"
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"math"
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

// Stat holds inode metadata returned by FsClient.Stat and FsPool.Stat.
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

// DirEntry represents a single entry returned by FsClient.Readdir and FsPool.Readdir.
type DirEntry struct {
	Name           string
	IsDelegation   bool
	Inode          uint64
	ChildShard     uint64
	ChildRootInode uint64
}

func statFromC(cs C.MorzeStat) Stat {
	return Stat{
		Inode:   uint64(cs.inode),
		Kind:    uint8(cs.kind),
		UID:     uint32(cs.uid),
		GID:     uint32(cs.gid),
		Mode:    uint16(cs.mode),
		Size:    uint64(cs.size),
		CtimeMS: uint64(cs.ctime_ms),
		MtimeMS: uint64(cs.mtime_ms),
	}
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
		} else {
			return nil, fmt.Errorf("invalid dir entry %q variant: neither Inode nor Delegation", name)
		}
		entries = append(entries, e)
	}
	return entries, nil
}
