package morze_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	morze "morze/client/lang/go"
)

func pickFreeUDPPort(tb testing.TB) int {
	tb.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		tb.Fatalf("ListenUDP: %v", err)
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).Port
}

func findBin(tb testing.TB, name string) string {
	tb.Helper()
	var envKey string
	switch name {
	case "cnode":
		envKey = "MORZE_CNODE_BIN"
	case "snode":
		envKey = "MORZE_SNODE_BIN"
	case "lfsnode":
		envKey = "MORZE_LFSNODE_BIN"
	case "morze-ctl":
		envKey = "MORZE_CTL_BIN"
	}
	if envKey != "" {
		if p := os.Getenv(envKey); p != "" {
			for _, candidate := range []string{p, filepath.Join("..", "..", "..", p)} {
				if info, err := os.Stat(candidate); err == nil && info.Mode()&0o111 != 0 {
					if abs, err := filepath.Abs(candidate); err == nil {
						return abs
					}
					return candidate
				}
			}
		}
	}
	for _, prefix := range []string{"../../../target/release/", "target/release/"} {
		p := filepath.Join(prefix, name)
		if info, err := os.Stat(p); err == nil && info.Mode()&0o111 != 0 {
			abs, err := filepath.Abs(p)
			if err == nil {
				return abs
			}
			return p
		}
	}
	tb.Fatalf("executable %q not found in target/release", name)
	return ""
}

func spawnCluster(tb testing.TB, rep string) string {
	tb.Helper()

	tmpdir := tb.TempDir()
	cnodeBin := findBin(tb, "cnode")
	snodeBin := findBin(tb, "snode")
	lfsnodeBin := findBin(tb, "lfsnode")
	ctlBin := findBin(tb, "morze-ctl")

	cnodePort := pickFreeUDPPort(tb)
	lfsPort := pickFreeUDPPort(tb)
	cnodeAddr := fmt.Sprintf("127.0.0.1:%d", cnodePort)
	lfsAddr := fmt.Sprintf("127.0.0.1:%d", lfsPort)
	anchorPath := filepath.Join(tmpdir, "anchor.json")
	cnodeData := filepath.Join(tmpdir, "cnode.redb")

	initCmd := exec.Command(cnodeBin, "init", "--peers", "1="+cnodeAddr, "--out", anchorPath)
	if out, err := initCmd.CombinedOutput(); err != nil {
		tb.Fatalf("cnode init failed: %v\n%s", err, out)
	}

	var procs []*exec.Cmd
	tb.Cleanup(func() {
		for _, cmd := range procs {
			if cmd.Process != nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
			}
		}
		for _, cmd := range procs {
			if cmd.Process != nil {
				_ = cmd.Wait()
			}
		}
	})

	start := func(bin string, args ...string) {
		cmd := exec.Command(bin, args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			tb.Fatalf("start %s failed: %v", bin, err)
		}
		procs = append(procs, cmd)
	}

	start(cnodeBin, "serve",
		"--id", "1",
		"--anchor", anchorPath,
		"--data", cnodeData,
		"--bind", cnodeAddr,
	)
	time.Sleep(500 * time.Millisecond)

	for i := 1; i <= 3; i++ {
		sport := pickFreeUDPPort(tb)
		start(snodeBin,
			"--mem",
			"--lanes", "1",
			"--bind-ip", "127.0.0.1",
			"--port", strconv.Itoa(sport),
			"--cnode-anchor", anchorPath,
			"--node-id", strconv.Itoa(i),
			"--rack", fmt.Sprintf("rack-%d", i),
		)
	}

	// Wait for all 3 snodes to register with cnode (first retry backoff is 2s).
	deadline := time.Now().Add(10 * time.Second)
	registered := false
	for time.Now().Before(deadline) {
		out, err := exec.Command(ctlBin, "nodes", "--anchor", anchorPath).CombinedOutput()
		if err == nil && bytes.Count(out, []byte("rack-")) >= 3 {
			registered = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !registered {
		out, _ := exec.Command(ctlBin, "nodes", "--anchor", anchorPath).CombinedOutput()
		tb.Fatalf("timed out waiting for 3 snodes to register:\n%s", out)
	}

	poolCmd := exec.Command(ctlBin, "pool", "create",
		"--anchor", anchorPath,
		"--id", "1",
		"--name", "pool1",
		"--rep", rep,
		"--pg-count", "16",
	)
	if out, err := poolCmd.CombinedOutput(); err != nil {
		tb.Fatalf("morze-ctl pool create failed: %v\n%s", err, out)
	}

	start(lfsnodeBin,
		"--id", "1",
		"--bind", lfsAddr,
		"--cnode-anchor", anchorPath,
	)
	time.Sleep(500 * time.Millisecond)

	return anchorPath
}

func initRootWithRetry(tb testing.TB, fs *morze.FsClient, poolID uint32) {
	tb.Helper()
	var lastErr error
	for attempt := 0; attempt < 20; attempt++ {
		err := fs.InitRoot(poolID)
		if err == nil {
			return
		}
		var me *morze.Error
		if errors.As(err, &me) && me.Code == morze.ErrAlreadyExists {
			return
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	tb.Fatalf("InitRoot(%d) failed after retries: %v", poolID, lastErr)
}

func TestE2EFsAndAppendHandle(t *testing.T) {
	anchor := spawnCluster(t, "3/2")

	fs, err := morze.OpenAnchor(anchor)
	if err != nil {
		t.Fatalf("OpenAnchor: %v", err)
	}
	defer fs.Close()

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

	// AppendHandle W=2 PerFlush + io.Writer interface.
	// Note: morze-ctl pool create sets allowed_protections to [default_protection]
	// only (no --allowed flag), so W=3 AppendHandle is tested on its own 3/3 pool
	// in BenchmarkAppendHandleW3OnSeal and via SnodeClient below.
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

	// ReadFile & Stat checks.
	got1, err := fs.ReadFile("/data/log1.bin")
	if err != nil {
		t.Fatalf("ReadFile(/data/log1.bin): %v", err)
	}
	if !bytes.Equal(got1, []byte("hello morze ")) {
		t.Fatalf("ReadFile(/data/log1.bin) = %q, want %q", got1, "hello morze ")
	}
	got2, err := fs.ReadFile("/data/log2.bin")
	if err != nil {
		t.Fatalf("ReadFile(/data/log2.bin): %v", err)
	}
	if !bytes.Equal(got2, []byte("durable-append")) {
		t.Fatalf("ReadFile(/data/log2.bin) = %q, want %q", got2, "durable-append")
	}

	st, err := fs.Stat("/data/log1.bin")
	if err != nil {
		t.Fatalf("Stat(/data/log1.bin): %v", err)
	}
	if st.Kind != morze.KindFile || st.Size != uint64(len(got1)) {
		t.Fatalf("Stat = %+v, want kind=%d size=%d", st, morze.KindFile, len(got1))
	}

	// Readdir, Rename, Unlink, Rmdir.
	entries, err := fs.Readdir("/data")
	if err != nil {
		t.Fatalf("Readdir(/data): %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("Readdir(/data) len = %d, want 2 (%+v)", len(entries), entries)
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

	// Fsck.
	report, err := fs.Fsck()
	if err != nil {
		t.Fatalf("Fsck: %v", err)
	}
	if report.IssueCount != 0 {
		t.Fatalf("Fsck issues = %d, want 0 (%+v)", report.IssueCount, report)
	}

	// Direct SnodeClient Append / Seal / Get / post-seal ErrSealed.
	sc, err := morze.OpenSnodeAnchor(anchor)
	if err != nil {
		t.Fatalf("OpenSnodeAnchor: %v", err)
	}
	defer sc.Close()

	const (
		poolID  uint32 = 1
		chunkLo uint64 = 0x123456
		chunkHi uint64 = 0x789abc
	)
	newLen, err := sc.Append(poolID, chunkLo, chunkHi, 0, []byte("abc"), 3, 2)
	if err != nil || newLen != 3 {
		t.Fatalf("snode Append 1 = (%d, %v), want (3, nil)", newLen, err)
	}
	newLen, err = sc.Append(poolID, chunkLo, chunkHi, 3, []byte("defg"), 3, 2)
	if err != nil || newLen != 7 {
		t.Fatalf("snode Append 2 = (%d, %v), want (7, nil)", newLen, err)
	}
	sealedLen, err := sc.Seal(poolID, chunkLo, chunkHi, 3, 2)
	if err != nil || sealedLen != 7 {
		t.Fatalf("snode Seal = (%d, %v), want (7, nil)", sealedLen, err)
	}
	gotChunk, err := sc.Get(poolID, chunkLo, chunkHi, 3, 2)
	if err != nil {
		t.Fatalf("snode Get: %v", err)
	}
	if !bytes.Equal(gotChunk, []byte("abcdefg")) {
		t.Fatalf("snode Get = %q, want %q", gotChunk, "abcdefg")
	}

	_, err = sc.Append(poolID, chunkLo, chunkHi, 7, []byte("x"), 3, 2)
	var me *morze.Error
	if !errors.As(err, &me) || me.Code != morze.ErrSealed {
		t.Fatalf("post-seal Append err = %v, want ErrSealed (%d)", err, morze.ErrSealed)
	}
}

func TestConcurrentCloseVsWrite(t *testing.T) {
	anchor := spawnCluster(t, "3/2")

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

func benchmarkAppendHandle(b *testing.B, repW uint8, name string) {
	anchor := spawnCluster(b, fmt.Sprintf("3/%d", repW))

	fs, err := morze.OpenAnchor(anchor)
	if err != nil {
		b.Fatalf("OpenAnchor: %v", err)
	}
	defer fs.Close()

	initRootWithRetry(b, fs, 1)

	path := "/" + name + ".bin"
	var createErr error
	for attempt := 0; attempt < 25; attempt++ {
		_, createErr = fs.Create(path)
		if createErr == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if createErr != nil {
		b.Fatalf("Create(%s): %v", path, createErr)
	}

	ah, err := fs.OpenAppend(path, morze.AppendOpts{
		RepN:          3,
		RepW:          repW,
		CommitMode:    morze.CommitOnSealOrRollover,
		MaxChunkBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		b.Fatalf("OpenAppend: %v", err)
	}

	payload := bytes.Repeat([]byte("m"), 4096)
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ah.Append(payload); err != nil {
			b.Fatalf("Append(%d): %v", i, err)
		}
	}
	b.StopTimer()
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "ops/s")
	}
	if err := ah.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}
}

func BenchmarkAppendHandleW2OnSeal(b *testing.B) {
	benchmarkAppendHandle(b, 2, "bench-w2-onseal")
}

func BenchmarkAppendHandleW3OnSeal(b *testing.B) {
	benchmarkAppendHandle(b, 3, "bench-w3-onseal")
}
