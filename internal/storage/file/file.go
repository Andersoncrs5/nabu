// Package file implementa raft.Storage em disco, com fsync.
package file

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

const stateFile = "raft-state.gob"

// Storage grava o estado persistente do Raft num único arquivo.
//
// Cada Save reescreve o arquivo inteiro de forma ATÔMICA:
//  1. escreve num arquivo temporário e faz fsync nele;
//  2. renomeia o temporário por cima do definitivo (rename é atômico);
//  3. faz fsync no diretório, para o rename sobreviver a uma queda de energia.
//
// Assim, depois de um crash o arquivo tem o estado antigo inteiro ou o novo
// inteiro, nunca metade de cada. Escrever direto no arquivo final poderia
// deixar um arquivo truncado, e o nó perderia o voto ou o log.
//
// Custo: O(tamanho do log) por Save. Suficiente para o v1; um WAL
// incremental (só anexar) fica para o v3+.
type Storage struct {
	dir string
}

// Open usa (e cria, se preciso) o diretório dir.
func Open(dir string) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("file storage: create dir %s: %w", dir, err)
	}
	return &Storage{dir: dir}, nil
}

func (s *Storage) Save(st raft.PersistentState) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(st); err != nil {
		return fmt.Errorf("file storage: encode: %w", err)
	}

	tmp, err := os.CreateTemp(s.dir, stateFile+".tmp-*")
	if err != nil {
		return fmt.Errorf("file storage: create temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // sem efeito se o rename já aconteceu

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return fmt.Errorf("file storage: write: %w", err)
	}
	if err := tmp.Sync(); err != nil { // fsync: dados no disco, não só no cache do SO
		tmp.Close()
		return fmt.Errorf("file storage: fsync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("file storage: close: %w", err)
	}

	if err := os.Rename(tmpName, filepath.Join(s.dir, stateFile)); err != nil {
		return fmt.Errorf("file storage: rename: %w", err)
	}
	return syncDir(s.dir)
}

func (s *Storage) Load() (raft.PersistentState, error) {
	var st raft.PersistentState
	data, err := os.ReadFile(filepath.Join(s.dir, stateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return st, nil // primeira execução
	}
	if err != nil {
		return st, fmt.Errorf("file storage: read: %w", err)
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&st); err != nil {
		return st, fmt.Errorf("file storage: decode: %w", err)
	}
	return st, nil
}

// syncDir faz fsync no diretório: é o que torna o rename durável.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("file storage: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("file storage: fsync dir: %w", err)
	}
	return nil
}
