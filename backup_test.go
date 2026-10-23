package pogreb

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/akrylysov/pogreb/fs"
	"github.com/akrylysov/pogreb/internal/assert"
)

const testDBBackupName = testDBName + ".backup"

type backupFailureFS struct {
	fs.FileSystem
	failure                        error
	failOpen, failWrite, failClose bool
	files                          []*backupFailureFile
}

func (f *backupFailureFS) OpenFile(name string, flag int, perm os.FileMode) (fs.File, error) {
	if f.failOpen {
		return nil, f.failure
	}
	file, err := f.FileSystem.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	tracked := &backupFailureFile{File: file, owner: f}
	f.files = append(f.files, tracked)
	return tracked, nil
}

type backupFailureFile struct {
	fs.File
	owner  *backupFailureFS
	closed bool
}

func (f *backupFailureFile) Write(p []byte) (int, error) {
	if f.owner.failWrite {
		return 0, f.owner.failure
	}
	return f.File.Write(p)
}

func (f *backupFailureFile) Close() error {
	f.closed = true
	err := f.File.Close()
	if f.owner.failClose {
		return f.owner.failure
	}
	return err
}

func TestBackupClosesFilesOnFailure(t *testing.T) {
	for _, mode := range []string{"destination open", "copy", "source close"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			db, err := Open(filepath.Join(root, "db"), &Options{FileSystem: fs.OS})
			assert.Nil(t, err)
			defer func() { assert.Nil(t, db.Close()) }()
			assert.Nil(t, db.Put([]byte("synthetic-key"), []byte("synthetic-value")))

			failure := errors.New("injected backup failure")
			src := &backupFailureFS{FileSystem: db.opts.FileSystem, failure: failure, failClose: mode == "source close"}
			dst := &backupFailureFS{FileSystem: db.opts.rootFS, failure: failure, failOpen: mode == "destination open", failWrite: mode == "copy"}
			db.opts.FileSystem, db.opts.rootFS = src, dst
			defer func() {
				for _, file := range append(src.files, dst.files...) {
					if !file.closed {
						_ = file.File.Close()
					}
				}
			}()

			assert.Equal(t, failure, db.Backup(filepath.Join(root, "backup")))
			for _, file := range append(src.files, dst.files...) {
				if !file.closed {
					t.Errorf("backup left file open after %s failure", mode)
				}
			}
		})
	}
}

func TestBackup(t *testing.T) {
	opts := &Options{
		maxSegmentSize:             1024,
		compactionMinSegmentSize:   520,
		compactionMinFragmentation: 0.02,
	}

	run := func(name string, f func(t *testing.T, db *DB)) bool {
		return t.Run(name, func(t *testing.T) {
			db, err := createTestDB(opts)
			assert.Nil(t, err)
			f(t, db)
			assert.Nil(t, db.Close())
			_ = cleanDir(testDBBackupName)
		})
	}

	run("empty", func(t *testing.T, db *DB) {
		assert.Nil(t, db.Backup(testDBBackupName))
		db2, err := Open(testDBBackupName, opts)
		assert.Nil(t, err)
		assert.Nil(t, db2.Close())
	})

	run("single segment", func(t *testing.T, db *DB) {
		assert.Nil(t, db.Put([]byte{0}, []byte{0}))
		assert.Equal(t, 1, countSegments(t, db))
		assert.Nil(t, db.Backup(testDBBackupName))
		db2, err := Open(testDBBackupName, opts)
		assert.Nil(t, err)
		v, err := db2.Get([]byte{0})
		assert.Equal(t, []byte{0}, v)
		assert.Nil(t, err)
		assert.Nil(t, db2.Close())
	})

	run("multiple segments", func(t *testing.T, db *DB) {
		for i := byte(0); i < 100; i++ {
			assert.Nil(t, db.Put([]byte{i}, []byte{i}))
		}
		assert.Equal(t, 3, countSegments(t, db))
		assert.Nil(t, db.Backup(testDBBackupName))
		db2, err := Open(testDBBackupName, opts)
		assert.Equal(t, 3, countSegments(t, db2))
		assert.Nil(t, err)
		for i := byte(0); i < 100; i++ {
			v, err := db2.Get([]byte{i})
			assert.Nil(t, err)
			assert.Equal(t, []byte{i}, v)
		}
		assert.Nil(t, db2.Close())
	})
}
