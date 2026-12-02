package journal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

func TestJournalCapacity(t *testing.T) {
	root := os.Getenv("TASKMESH_JOURNAL_EVIDENCE")
	if root == "" {
		t.Skip("需提供独立容量证据目录")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, c := range []struct {
		name                 string
		total, batch, repeat int
	}{
		{"e0-1k", 1000, 1, 0}, {"e0-10k", 10000, 1, 0}, {"e1-b32", 10000, 32, 0}, {"e1-b64", 10000, 64, 0}, {"e1-b128", 10000, 128, 0},
		{"e2-b64-d0-repeat", 10000, 64, 0}, {"e2-b64-d10", 10000, 64, 10}, {"e2-b64-d50", 10000, 64, 50},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(root, c.name+".sqlite")
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("需要空容量库 %s", path)
			}
			r, err := OpenReceiver(ctx, Config{Path: path, ExecutorID: "node-a"})
			must(t, err)
			defer r.Close()
			mode, sync, err := r.Settings(ctx)
			must(t, err)
			var busy, checkpoint int
			var version string
			must(t, r.db.QueryRow("SELECT sqlite_version()").Scan(&version))
			must(t, r.db.QueryRow("PRAGMA busy_timeout").Scan(&busy))
			must(t, r.db.QueryRow("PRAGMA wal_autocheckpoint").Scan(&checkpoint))
			if mode != "wal" || sync != 2 || busy != 3000 || checkpoint != 1000 {
				t.Fatal(mode, sync, busy, checkpoint)
			}
			unique := c.total - c.total*c.repeat/100
			inputs := make([]Input, 0, c.total)
			expected := make(map[string]Input, unique)
			sizes := make([]int, 0, c.total)
			for i := range unique {
				f := fixture(int64(i+1), 1)
				expected[f.MessageID] = f
				inputs = append(inputs, f)
				sizes = append(sizes, len(f.Body))
				if (c.repeat == 10 && i%9 == 8) || c.repeat == 50 {
					inputs = append(inputs, f)
					sizes = append(sizes, len(f.Body))
				}
			}
			for len(inputs) < c.total {
				inputs = append(inputs, inputs[0])
				sizes = append(sizes, len(inputs[0].Body))
			}
			if len(inputs) != c.total {
				t.Fatal(len(inputs))
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			newCount, duplicateCount, conflictCount, sqlCount, txCount := 0, 0, 0, 0, 0
			var commit time.Duration
			latency := make([]float64, 0, c.total)
			batchSizes := map[int]int{}
			start := time.Now()
			for batch := range slices.Chunk(inputs, c.batch) {
				at := time.Now()
				out, stats, err := r.ReceiveBatch(ctx, 1, batch)
				elapsed := float64(time.Since(at)) / float64(time.Millisecond)
				must(t, err)
				batchSizes[len(batch)]++
				sqlCount += stats.SQL
				txCount += stats.Transactions
				commit += stats.CommitTime
				for i, x := range out {
					if x.MessageID != batch[i].MessageID {
						t.Fatal(i, x)
					}
					switch x.Status {
					case Stored:
						newCount++
					case Duplicate:
						duplicateCount++
					case Conflict:
						conflictCount++
					default:
						t.Fatal(x)
					}
					latency = append(latency, elapsed)
				}
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			size := func(p string) int64 {
				stat, e := os.Stat(p)
				if os.IsNotExist(e) {
					return 0
				}
				must(t, e)
				return stat.Size()
			}
			mainBytes, walBytes, shmBytes := size(path), size(path+"-wal"), size(path+"-shm")
			check, err := openDB(ctx, path, 3000)
			must(t, err)
			defer check.Close()
			rows, err := check.QueryContext(ctx, "SELECT seq,message_id,body,digest,state,stored_us FROM journal_receipts ORDER BY seq")
			must(t, err)
			for rows.Next() {
				x, err := scanReceipt(rows)
				must(t, err)
				want, ok := expected[x.Envelope.MessageID]
				e, err := decode(want)
				must(t, err)
				if !ok || x.Envelope != e || !bytes.Equal(x.Body, want.Body) || x.State != "STORED" {
					t.Fatal(x.Envelope)
				}
				delete(expected, x.Envelope.MessageID)
			}
			must(t, rows.Err())
			must(t, rows.Close())
			var conflicts int
			must(t, check.QueryRowContext(ctx, "SELECT COUNT(*) FROM journal_conflicts").Scan(&conflicts))
			if len(expected) != 0 || newCount != unique || duplicateCount != c.total-unique || conflictCount != 0 || conflicts != 0 {
				t.Fatal(len(expected), newCount, duplicateCount, conflictCount, conflicts)
			}
			var cpBusy, cpPages, cpWritten int
			must(t, r.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&cpBusy, &cpPages, &cpWritten))
			slices.Sort(latency)
			slices.Sort(sizes)
			record := map[string]any{
				"round": c.name, "inputs": c.total, "batch": c.batch, "batch_sizes": batchSizes, "duplicate_pct_of_input": c.repeat,
				"unique": unique, "stored": newCount, "duplicate": duplicateCount, "conflict": conflictCount,
				"sql": sqlCount, "transactions": txCount, "commit_ms": float64(commit) / float64(time.Millisecond),
				"latency_ms":             []float64{latency[(len(latency)*50-1)/100], latency[(len(latency)*95-1)/100], latency[(len(latency)*99-1)/100]},
				"body_bytes_min_p50_max": []int{sizes[0], sizes[len(sizes)/2], sizes[len(sizes)-1]}, "wall_seconds": elapsed.Seconds(),
				"unique_rate": float64(unique) / elapsed.Seconds(), "input_rate": float64(c.total) / elapsed.Seconds(),
				"db_bytes": mainBytes, "wal_bytes": walBytes, "shm_bytes": shmBytes, "checkpoint": []int{cpBusy, cpPages, cpWritten},
				"sqlite": version, "journal_mode": mode, "synchronous": sync, "busy_timeout_ms": busy, "checkpoint_pages": checkpoint,
				"pool_max_open": r.db.Stats().MaxOpenConnections, "writers": 1, "busy_or_locked": 0, "write_retries": 0,
				"alloc_bytes": after.TotalAlloc - before.TotalAlloc, "cpu": "NOT_MEASURED", "disk_latency": "NOT_MEASURED", "verified": true,
			}
			blob, err := json.MarshalIndent(record, "", "  ")
			must(t, err)
			must(t, os.WriteFile(filepath.Join(root, c.name+".json"), blob, 0600))
			fmt.Printf("%s unique=%d duplicate=%d %.1f unique/s transactions=%d\n", c.name, newCount, duplicateCount, float64(unique)/elapsed.Seconds(), txCount)
		})
	}
}
