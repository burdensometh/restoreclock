package service

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var ErrIdempotencyConflict = errors.New("idempotency key reused with another request")

type Receipt struct {
	Key           string    `json:"key"`
	RequestDigest string    `json:"request_digest"`
	ResourceID    string    `json:"resource_id"`
	CreatedAt     time.Time `json:"created_at"`
}

type Receipts struct {
	Root string
	mu   sync.Mutex
}

func (r *Receipts) LookupOrPut(key string, request []byte, resourceID string, now time.Time) (Receipt, bool, error) {
	if strings.TrimSpace(key) == "" {
		return Receipt{}, false, errors.New("idempotency key is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	sum := sha256.Sum256(request)
	digest := hex.EncodeToString(sum[:])
	path := filepath.Join(r.Root, safeName(key)+".json")
	if b, err := os.ReadFile(path); err == nil {
		var old Receipt
		if err = json.Unmarshal(b, &old); err != nil {
			return Receipt{}, false, err
		}
		if old.RequestDigest != digest {
			return Receipt{}, false, fmt.Errorf("%w: %s", ErrIdempotencyConflict, key)
		}
		return old, true, nil
	} else if !os.IsNotExist(err) {
		return Receipt{}, false, err
	}
	receipt := Receipt{Key: key, RequestDigest: digest, ResourceID: resourceID, CreatedAt: now}
	b, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return Receipt{}, false, err
	}
	if err = os.MkdirAll(r.Root, 0o755); err != nil {
		return Receipt{}, false, err
	}
	f, err := os.CreateTemp(r.Root, ".receipt-*")
	if err != nil {
		return Receipt{}, false, err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(append(b, '\n')); err != nil {
		f.Close()
		return Receipt{}, false, err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return Receipt{}, false, err
	}
	if err = f.Close(); err != nil {
		return Receipt{}, false, err
	}
	if err = os.Rename(name, path); err != nil {
		return Receipt{}, false, err
	}
	return receipt, false, nil
}

func safeName(v string) string { sum := sha256.Sum256([]byte(v)); return hex.EncodeToString(sum[:]) }
