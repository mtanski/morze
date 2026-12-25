package morze_test

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
	case "snode-fsck":
		envKey = "MORZE_SNODE_FSCK_BIN"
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
			if abs, err := filepath.Abs(p); err == nil {
				return abs
			}
			return p
		}
	}
	tb.Fatalf("executable %q not found in target/release", name)
	return ""
}

func spawnCluster(tb testing.TB, rep string, allowed string) string {
	tb.Helper()

	tmpdir := tb.TempDir()
	cnodeBin := findBin(tb, "cnode")
	snodeBin := findBin(tb, "snode")
	snodeFsckBin := findBin(tb, "snode-fsck")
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
		for i := len(procs) - 1; i >= 0; i-- {
			if procs[i].Process != nil {
				_ = procs[i].Process.Signal(syscall.SIGTERM)
			}
		}
		for i := len(procs) - 1; i >= 0; i-- {
			if procs[i].Process != nil {
				_ = procs[i].Wait()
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

	// Wait for cnode leader election.
	leaderDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(leaderDeadline) {
		if err := exec.Command(ctlBin, "node", "list", "--cnode-anchor", anchorPath).Run(); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	for i := 1; i <= 3; i++ {
		imgPath := filepath.Join(tmpdir, fmt.Sprintf("snode-%d.mzex", i))
		fmtCmd := exec.Command(snodeFsckBin, "format-extent", imgPath,
			"--class", "nvme",
			"--shards", "4",
			"--unit-mib", "1",
			"--units", "32",
			"--meta-mib", "1",
		)
		if out, err := fmtCmd.CombinedOutput(); err != nil {
			tb.Fatalf("snode-fsck format-extent failed: %v\n%s", err, out)
		}
		sport := pickFreeUDPPort(tb)
		start(snodeBin,
			"--device", imgPath,
			"--lanes", "1",
			"--bind-ip", "127.0.0.1",
			"--port", strconv.Itoa(sport),
			"--cnode-anchor", anchorPath,
			"--node-id", strconv.Itoa(i),
			"--rack", fmt.Sprintf("rack-%d", i),
		)
	}

	deadline := time.Now().Add(10 * time.Second)
	registered := false
	for time.Now().Before(deadline) {
		out, err := exec.Command(ctlBin, "node", "list", "--cnode-anchor", anchorPath).CombinedOutput()
		if err == nil && bytes.Count(out, []byte("rack-")) >= 3 {
			registered = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !registered {
		out, _ := exec.Command(ctlBin, "node", "list", "--cnode-anchor", anchorPath).CombinedOutput()
		tb.Fatalf("timed out waiting for 3 snodes to register:\n%s", out)
	}

	poolArgs := []string{
		"pool", "create",
		"--cnode-anchor", anchorPath,
		"--id", "1",
		"--name", "pool1",
		"--rep", rep,
		"--pg-count", "16",
	}
	if allowed != "" {
		poolArgs = append(poolArgs, "--allowed", allowed)
	}
	if out, err := exec.Command(ctlBin, poolArgs...).CombinedOutput(); err != nil {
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
	for attempt := 0; attempt < 25; attempt++ {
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

func assertErrCode(t *testing.T, err error, want int32, label string) {
	t.Helper()
	var me *morze.Error
	if !errors.As(err, &me) || me.Code != want {
		t.Fatalf("%s: err = %v, want code %d", label, err, want)
	}
}

func benchmarkAppendHandle(b *testing.B, repW uint8, name string) {
	anchor := spawnCluster(b, fmt.Sprintf("3/%d", repW), "")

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
