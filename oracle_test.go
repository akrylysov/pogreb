package pogreb

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/akrylysov/pogreb/internal/assert"
)

// checkOracle checks that the DB holds the same data as the oracle.
func checkOracle(t *testing.T, db *DB, oracle map[string][]byte, numKeys int) {
	t.Helper()
	assert.Equal(t, uint32(len(oracle)), db.Count())
	for i := range numKeys {
		key := strconv.Itoa(i)
		value, err := db.Get([]byte(key))
		assert.Nil(t, err)
		assert.Equal(t, oracle[key], value)
	}
	numItems := 0
	for it := db.Items(); ; numItems++ {
		key, value, err := it.Next()
		if err == ErrIterationDone {
			break
		}
		assert.Nil(t, err)
		assert.Equal(t, oracle[string(key)], value)
	}
	assert.Equal(t, len(oracle), numItems)
}

// TestRandomizedOracle runs random operations against the DB and an oracle, and checks that they hold the same data.
func TestRandomizedOracle(t *testing.T) {
	const (
		numKeys = 200
		numOps  = 10000
	)
	r := rand.New(rand.NewSource(*randSeed))
	hashSeed := r.Uint32()
	opts := &Options{
		FileSystem:                 testFS,
		maxSegmentSize:             1024,
		compactionMinSegmentSize:   512,
		compactionMinFragmentation: r.Float32(),
	}
	oracle := map[string][]byte{}

	db, err := createTestDB(opts)
	assert.Nil(t, err)
	db.hashSeed = hashSeed

	for op := 1; op <= numOps; op++ {
		key := strconv.Itoa(r.Intn(numKeys))
		if r.Intn(2) == 0 {
			value := []byte(strconv.Itoa(op))
			assert.Nil(t, db.Put([]byte(key), value))
			oracle[key] = value
		} else {
			assert.Nil(t, db.Delete([]byte(key)))
			delete(oracle, key)
		}
		if op%100 == 0 {
			_, err := db.Compact()
			assert.Nil(t, err)
			assert.Nil(t, db.Close())
			db, err = Open(testDBName, opts)
			assert.Nil(t, err)
			checkOracle(t, db, oracle, numKeys)
		}
	}

	// Simulate a crash.
	assert.Nil(t, db.Close())
	assert.Nil(t, touchFile(testFS, filepath.Join(testDBName, lockName)))
	db, err = Open(testDBName, opts)
	assert.Nil(t, err)
	checkOracle(t, db, oracle, numKeys)
	assert.Nil(t, db.Close())
}

type oracleWorker struct {
	r        *rand.Rand
	firstKey int
	numKeys  int
	oracle   map[string][]byte
}

func (w *oracleWorker) run(db *DB, numOps int) error {
	for op := 1; op <= numOps; op++ {
		key := strconv.Itoa(w.firstKey + w.r.Intn(w.numKeys))
		switch w.r.Intn(3) {
		case 0:
			value := []byte(strconv.Itoa(w.r.Int()))
			if err := db.Put([]byte(key), value); err != nil {
				return fmt.Errorf("put %s: %w", key, err)
			}
			w.oracle[key] = value
		case 1:
			if err := db.Delete([]byte(key)); err != nil {
				return fmt.Errorf("delete %s: %w", key, err)
			}
			delete(w.oracle, key)
		case 2:
			value, err := db.Get([]byte(key))
			if err != nil {
				return fmt.Errorf("get %s: %w", key, err)
			}
			if !bytes.Equal(w.oracle[key], value) {
				return fmt.Errorf("get %s: expected %q; got %q", key, w.oracle[key], value)
			}
		}
		if op%100 == 0 {
			if err := w.checkItems(db); err != nil {
				return fmt.Errorf("items: %w", err)
			}
			if _, err := db.FileSize(); err != nil {
				return fmt.Errorf("file size: %w", err)
			}
		}
	}
	return nil
}

func (w *oracleWorker) checkItems(db *DB) error {
	seen := map[string]bool{}
	for it := db.Items(); ; {
		key, value, err := it.Next()
		if err == ErrIterationDone {
			break
		}
		if err != nil {
			return err
		}
		n, err := strconv.Atoi(string(key))
		if err != nil {
			return err
		}
		if n < w.firstKey || n >= w.firstKey+w.numKeys {
			// The key belongs to another worker.
			continue
		}
		expected, ok := w.oracle[string(key)]
		if !ok {
			return fmt.Errorf("deleted key %s returned", key)
		}
		if !bytes.Equal(expected, value) {
			return fmt.Errorf("key %s: expected %q; got %q", key, expected, value)
		}
		seen[string(key)] = true
	}
	if len(seen) != len(w.oracle) {
		return fmt.Errorf("expected %d keys; got %d", len(w.oracle), len(seen))
	}
	return nil
}

func TestRandomizedOracleConcurrent(t *testing.T) {
	const (
		numWorkers    = 4
		keysPerWorker = 50
		numRounds     = 10
		opsPerWorker  = 500 // Number of operations per round.
	)
	r := rand.New(rand.NewSource(*randSeed))
	opts := &Options{
		FileSystem:                 testFS,
		maxSegmentSize:             1024,
		compactionMinSegmentSize:   512,
		compactionMinFragmentation: r.Float32() / 2, // Low enough to keep compaction busy.
	}
	workers := make([]*oracleWorker, numWorkers)
	for i := range workers {
		workers[i] = &oracleWorker{
			r:        rand.New(rand.NewSource(r.Int63())),
			firstKey: i * keysPerWorker,
			numKeys:  keysPerWorker,
			oracle:   map[string][]byte{},
		}
	}

	db, err := createTestDB(opts)
	assert.Nil(t, err)

	for range numRounds {
		workerErrs := make(chan error, numWorkers)
		for _, w := range workers {
			go func() {
				workerErrs <- w.run(db, opsPerWorker)
			}()
		}

		ctx, cancel := context.WithCancel(context.Background())
		compactionErr := make(chan error, 1)
		go func() {
			var err error
			for err == nil && ctx.Err() == nil {
				_, err = db.Compact()
			}
			compactionErr <- err
		}()

		var errs []error
		for range numWorkers {
			errs = append(errs, <-workerErrs)
		}
		cancel()
		errs = append(errs, <-compactionErr)
		for _, err := range errs {
			assert.Nil(t, err)
		}

		oracle := map[string][]byte{}
		for _, w := range workers {
			for key, value := range w.oracle {
				oracle[key] = value
			}
		}
		checkOracle(t, db, oracle, numWorkers*keysPerWorker)

		assert.Nil(t, db.Close())
		if r.Intn(2) == 0 {
			// Simulate a crash, the DB has to rebuild the index from the segments.
			assert.Nil(t, touchFile(testFS, filepath.Join(testDBName, lockName)))
		}
		db, err = Open(testDBName, opts)
		assert.Nil(t, err)
		checkOracle(t, db, oracle, numWorkers*keysPerWorker)
	}
	assert.Nil(t, db.Close())
}
