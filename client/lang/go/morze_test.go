package morze_test

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	morze "morze/client/lang/go"
)

func TestHandleValidationAndNilClose(t *testing.T) {
	// Double-Close / nil-Close idempotency for every handle wrapper.
	var nilFs *morze.FsClient
	var nilPool *morze.FsPool
	var nilAh *morze.AppendHandle
	var nilRh *morze.ReadHandle
	var nilSc *morze.SnodeClient
	var nilGpuSc *morze.GpuSnodeClient
	var nilGpuFs *morze.GpuFsClient

	if err := nilFs.Close(); err != nil {
		t.Fatalf("nilFs.Close: %v", err)
	}
	if err := nilPool.Close(); err != nil {
		t.Fatalf("nilPool.Close: %v", err)
	}
	if err := nilAh.Close(); err != nil {
		t.Fatalf("nilAh.Close: %v", err)
	}
	nilAh.Free()
	if err := nilRh.Close(); err != nil {
		t.Fatalf("nilRh.Close: %v", err)
	}
	if err := nilSc.Close(); err != nil {
		t.Fatalf("nilSc.Close: %v", err)
	}
	if err := nilGpuSc.Close(); err != nil {
		t.Fatalf("nilGpuSc.Close: %v", err)
	}
	if err := nilGpuFs.Close(); err != nil {
		t.Fatalf("nilGpuFs.Close: %v", err)
	}

	// Zero-value (closed) handles must also double-Close cleanly.
	var closedFs morze.FsClient
	var closedPool morze.FsPool
	var closedAh morze.AppendHandle
	var closedRh morze.ReadHandle
	var closedSc morze.SnodeClient
	var closedGpuSc morze.GpuSnodeClient
	var closedGpuFs morze.GpuFsClient

	for i := 0; i < 2; i++ {
		if err := closedFs.Close(); err != nil {
			t.Fatalf("closedFs.Close(%d): %v", i, err)
		}
		if err := closedPool.Close(); err != nil {
			t.Fatalf("closedPool.Close(%d): %v", i, err)
		}
		if err := closedAh.Close(); err != nil {
			t.Fatalf("closedAh.Close(%d): %v", i, err)
		}
		closedAh.Free()
		if err := closedRh.Close(); err != nil {
			t.Fatalf("closedRh.Close(%d): %v", i, err)
		}
		if err := closedSc.Close(); err != nil {
			t.Fatalf("closedSc.Close(%d): %v", i, err)
		}
		if err := closedGpuSc.Close(); err != nil {
			t.Fatalf("closedGpuSc.Close(%d): %v", i, err)
		}
		if err := closedGpuFs.Close(); err != nil {
			t.Fatalf("closedGpuFs.Close(%d): %v", i, err)
		}
	}

	// EvictPtr validation on nil, closed, and devPtr == 0.
	_, err := nilGpuSc.EvictPtr(0x1000)
	assertErrCode(t, err, morze.ErrInvalidArg, "nilGpuSc.EvictPtr")
	_, err = closedGpuSc.EvictPtr(0)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuSc.EvictPtr(0)")
	_, err = closedGpuSc.EvictPtr(0x1000)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuSc.EvictPtr(0x1000)")

	_, err = nilGpuFs.EvictPtr(0x1000)
	assertErrCode(t, err, morze.ErrInvalidArg, "nilGpuFs.EvictPtr")
	_, err = closedGpuFs.EvictPtr(0)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuFs.EvictPtr(0)")
	_, err = closedGpuFs.EvictPtr(0x1000)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuFs.EvictPtr(0x1000)")

	// Negative length validation on GPU clients.
	_, err = closedGpuSc.GetIntoPtr(1, 1, 0, 3, 2, nil, -1, nil)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuSc.GetIntoPtr(-1)")
	_, err = closedGpuFs.ReadIntoPtr("/x", 0, -1, nil, nil)
	assertErrCode(t, err, morze.ErrInvalidArg, "closedGpuFs.ReadIntoPtr(-1)")
}

func TestE2EFsPoolLocksAndFinalizers(t *testing.T) {
	anchor := spawnCluster(t, "3/2", "3/2,3/3")

	fs, err := morze.OpenAnchor(anchor)
	if err != nil {
		t.Fatalf("OpenAnchor: %v", err)
	}
	initRootWithRetry(t, fs, 1)

	var mkdirErr error
	for attempt := 0; attempt < 25; attempt++ {
		_, mkdirErr = fs.Mkdir("/data")
		if mkdirErr == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if mkdirErr != nil {
		t.Fatalf("Mkdir(/data): %v", mkdirErr)
	}
	if _, err := fs.Create("/data/log1.bin"); err != nil {
		t.Fatalf("Create(/data/log1.bin): %v", err)
	}

	// AppendHandle W=2 OnSeal (also exercise empty []byte{} safely).
	ah, err := fs.OpenAppend("/data/log1.bin", morze.AppendOpts{
		RepN:          3,
		RepW:          2,
		CommitMode:    morze.CommitOnSealOrRollover,
		MaxChunkBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("OpenAppend W=2 OnSeal: %v", err)
	}
	if off, err := ah.Append([]byte{}); err != nil || off != 0 {
		t.Fatalf("Append(empty) = (%d, %v), want (0, nil)", off, err)
	}
	p1 := []byte("hello ")
	p2 := []byte("morze ")
	if off, err := ah.Append(p1); err != nil || off != uint64(len(p1)) {
		t.Fatalf("Append(p1) = (%d, %v), want (%d, nil)", off, err, len(p1))
	}
	if off, err := ah.Append(p2); err != nil || off != uint64(len(p1)+len(p2)) {
		t.Fatalf("Append(p2) = (%d, %v), want (%d, nil)", off, err, len(p1)+len(p2))
	}
	if err := ah.Close(); err != nil {
		t.Fatalf("Close W=2 OnSeal: %v", err)
	}
	// Double-Close must be idempotent.
	if err := ah.Close(); err != nil {
		t.Fatalf("second ah.Close: %v", err)
	}

	// ReadHandle zero-lfsnode-RPC read and double-Close.
	rh, err := fs.OpenRead("/data/log1.bin")
	if err != nil {
		t.Fatalf("OpenRead: %v", err)
	}
	if rh.Size() != 12 {
		t.Fatalf("ReadHandle.Size() = %d, want 12", rh.Size())
	}
	buf := make([]byte, 5)
	n, err := rh.ReadAt(buf, 6)
	if err != nil || n != 5 || string(buf) != "morze" {
		t.Fatalf("ReadAt = (%d, %q, %v), want (5, %q, nil)", n, buf, err, "morze")
	}
	if err := rh.Close(); err != nil {
		t.Fatalf("rh.Close: %v", err)
	}
	if err := rh.Close(); err != nil {
		t.Fatalf("second rh.Close: %v", err)
	}

	// AppendHandle W=2 PerFlush + io.Writer interface.
	if _, err := fs.Create("/data/log2.bin"); err != nil {
		t.Fatalf("Create(/data/log2.bin): %v", err)
	}
	ah2, err := fs.OpenAppend("/data/log2.bin", morze.AppendOpts{
		RepN:          3,
		RepW:          2,
		CommitMode:    morze.CommitPerFlush,
		MaxChunkBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("OpenAppend W=2 PerFlush: %v", err)
	}
	var w io.Writer = ah2
	if n, err := w.Write([]byte("durable-")); err != nil || n != 8 {
		t.Fatalf("Write(durable-) = (%d, %v), want (8, nil)", n, err)
	}
	if n, err := w.Write([]byte("append")); err != nil || n != 6 {
		t.Fatalf("Write(append) = (%d, %v), want (6, nil)", n, err)
	}
	if off, err := ah2.FlushMeta(); err != nil || off != 14 {
		t.Fatalf("FlushMeta = (%d, %v), want (14, nil)", off, err)
	}
	if err := ah2.Close(); err != nil {
		t.Fatalf("Close W=2 PerFlush: %v", err)
	}

	// Fenced LockFile / UnlockFile.
	epoch, err := fs.LockFile("/data/log1.bin", 42, 30_000)
	if err != nil || epoch == 0 {
		t.Fatalf("LockFile = (%d, %v), want (>0, nil)", epoch, err)
	}
	if err := fs.UnlockFile("/data/log1.bin", 42, epoch+100); err == nil {
		t.Fatalf("UnlockFile with stale epoch succeeded, want error")
	}
	if err := fs.UnlockFile("/data/log1.bin", 42, epoch); err != nil {
		t.Fatalf("UnlockFile with valid epoch: %v", err)
	}

	// ReadFile, ReadInto, ReadRange, Stat, Readdir, Rename, Unlink, Rmdir.
	got1, err := fs.ReadFile("/data/log1.bin")
	if err != nil || !bytes.Equal(got1, []byte("hello morze ")) {
		t.Fatalf("ReadFile(/data/log1.bin) = (%q, %v)", got1, err)
	}
	into := make([]byte, 32)
	if n, err := fs.ReadInto("/data/log2.bin", into); err != nil || string(into[:n]) != "durable-append" {
		t.Fatalf("ReadInto = (%d, %q, %v)", n, into[:n], err)
	}
	st, err := fs.Stat("/data/log1.bin")
	if err != nil || st.Kind != morze.KindFile || st.Size != uint64(len(got1)) {
		t.Fatalf("Stat = (%+v, %v)", st, err)
	}
	entries, err := fs.Readdir("/data")
	if err != nil || len(entries) != 2 {
		t.Fatalf("Readdir(/data) = (%+v, %v), want 2 entries", entries, err)
	}
	if err := fs.Rename("/data/log1.bin", "/data/log1-renamed.bin"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := fs.Unlink("/data/log1-renamed.bin"); err != nil {
		t.Fatalf("Unlink log1-renamed.bin: %v", err)
	}
	if err := fs.Unlink("/data/log2.bin"); err != nil {
		t.Fatalf("Unlink log2.bin: %v", err)
	}
	if err := fs.Rmdir("/data"); err != nil {
		t.Fatalf("Rmdir(/data): %v", err)
	}

	// FsPool basic operations + invalid ULRC shape rejection.
	pool, err := morze.OpenPool(anchor, 2)
	if err != nil {
		t.Fatalf("OpenPool: %v", err)
	}
	if err := pool.MkdirP("/pool/sub"); err != nil {
		t.Fatalf("pool.MkdirP: %v", err)
	}
	poolPayload := bytes.Repeat([]byte("p"), 4096)
	if err := pool.PutFile("/pool/sub/obj.bin", poolPayload); err != nil {
		t.Fatalf("pool.PutFile: %v", err)
	}
	readBuf := make([]byte, len(poolPayload))
	if n, err := pool.ReadRange("/pool/sub/obj.bin", 0, readBuf); err != nil || !bytes.Equal(readBuf[:n], poolPayload) {
		t.Fatalf("pool.ReadRange = (%d, %v)", n, err)
	}
	if err := pool.PutFileULRC("/pool/sub/bad-ulrc.bin", poolPayload, 0, 1, 1, 1024); err == nil {
		t.Fatalf("pool.PutFileULRC with k=0 succeeded, want error")
	}
	if err := pool.ReencodeFileULRC("/pool/sub/obj.bin", 0, 1, 1, 1024); err == nil {
		t.Fatalf("pool.ReencodeFileULRC with k=0 succeeded, want error")
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("second pool.Close: %v", err)
	}

	// Fsck.
	report, err := fs.Fsck()
	if err != nil || report.IssueCount != 0 {
		t.Fatalf("Fsck = (%+v, %v), want 0 issues", report, err)
	}

	// Direct SnodeClient Append / Seal / Get / post-seal ErrSealed + double-Close.
	sc, err := morze.OpenSnodeAnchor(anchor)
	if err != nil {
		t.Fatalf("OpenSnodeAnchor: %v", err)
	}
	const (
		poolID  uint32 = 1
		chunkLo uint64 = 0x123456
		chunkHi uint64 = 0x789abc
	)
	if newLen, err := sc.Append(poolID, chunkLo, chunkHi, 0, []byte("abc"), 3, 2); err != nil || newLen != 3 {
		t.Fatalf("snode Append 1 = (%d, %v), want (3, nil)", newLen, err)
	}
	if newLen, err := sc.Append(poolID, chunkLo, chunkHi, 3, []byte("defg"), 3, 2); err != nil || newLen != 7 {
		t.Fatalf("snode Append 2 = (%d, %v), want (7, nil)", newLen, err)
	}
	if sealedLen, err := sc.Seal(poolID, chunkLo, chunkHi, 3, 2); err != nil || sealedLen != 7 {
		t.Fatalf("snode Seal = (%d, %v), want (7, nil)", sealedLen, err)
	}
	if gotChunk, err := sc.Get(poolID, chunkLo, chunkHi, 3, 2); err != nil || !bytes.Equal(gotChunk, []byte("abcdefg")) {
		t.Fatalf("snode Get = (%q, %v)", gotChunk, err)
	}
	_, err = sc.Append(poolID, chunkLo, chunkHi, 7, []byte("x"), 3, 2)
	assertErrCode(t, err, morze.ErrSealed, "post-seal Append")
	if err := sc.Close(); err != nil {
		t.Fatalf("sc.Close: %v", err)
	}
	if err := sc.Close(); err != nil {
		t.Fatalf("second sc.Close: %v", err)
	}

	// Finalizer execution smoke test: open handles, drop without Close, force GC.
	func() {
		f2, err := morze.OpenAnchor(anchor)
		if err != nil {
			t.Fatalf("OpenAnchor (finalizer): %v", err)
		}
		_, _ = f2.OpenRead("/pool/sub/obj.bin")
		_, _ = morze.OpenPool(anchor, 1)
		_, _ = morze.OpenSnodeAnchor(anchor)
	}()
	runtime.GC()
	runtime.GC()
	time.Sleep(100 * time.Millisecond)

	if err := fs.Close(); err != nil {
		t.Fatalf("fs.Close: %v", err)
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("second fs.Close: %v", err)
	}
}

func TestConcurrentCloseVsWrite(t *testing.T) {
	anchor := spawnCluster(t, "3/2", "3/2,3/3")

	fs, err := morze.OpenAnchor(anchor)
	if err != nil {
		t.Fatalf("OpenAnchor: %v", err)
	}
	initRootWithRetry(t, fs, 1)

	var createErr error
	for attempt := 0; attempt < 25; attempt++ {
		_, createErr = fs.Create("/race.bin")
		if createErr == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if createErr != nil {
		t.Fatalf("Create(/race.bin): %v", createErr)
	}

	ah, err := fs.OpenAppend("/race.bin", morze.AppendOpts{
		RepN:          3,
		RepW:          2,
		CommitMode:    morze.CommitOnSealOrRollover,
		MaxChunkBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("OpenAppend: %v", err)
	}

	var wg sync.WaitGroup
	payload := []byte("race-check-payload")
	started := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		close(started)
		for i := 0; i < 64; i++ {
			_, werr := ah.Write(payload)
			if werr != nil {
				var me *morze.Error
				if !errors.As(werr, &me) || me.Code != morze.ErrInvalidArg {
					t.Errorf("unexpected Write error after concurrent Close: %v", werr)
				}
				return
			}
		}
	}()

	<-started
	if err := fs.Close(); err != nil {
		t.Errorf("fs.Close: %v", err)
	}
	wg.Wait()

	// Closing ah after fs is already closed must not panic or UAF.
	_ = ah.Close()
}
