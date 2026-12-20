package pogreb

import (
	"encoding/gob"

	"github.com/akrylysov/pogreb/fs"
)

func readGobFile(fsys fs.FileSystem, name string, v interface{}) error {
	f, err := openFile(fsys, name, openFileFlags{readOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	dec := gob.NewDecoder(f)
	return dec.Decode(v)
}

func writeGobFile(fsys fs.FileSystem, name string, v interface{}) error {
	f, err := openFile(fsys, name, openFileFlags{truncate: true})
	if err != nil {
		return err
	}
	enc := gob.NewEncoder(f)
	if err := enc.Encode(v); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
