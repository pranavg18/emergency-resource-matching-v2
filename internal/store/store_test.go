package store

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

const key = "request:11111111-1111-4111-8111-111111111111"

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestValuesRoundTripByteForByte(t *testing.T) {
	s := open(t)
	for _, value := range []string{"a\x00b", `{"emoji":"🌊"}`, " <&>"} {
		if _, err := s.Put(key, value, nil); err != nil {
			t.Fatal(err)
		}
		got, err := s.Get(key)
		if err != nil || got.Value != value {
			t.Fatalf("Get = %q, %v; want %q", got.Value, err, value)
		}
	}
}

func TestConditionalWritesHaveOneWinner(t *testing.T) {
	s := open(t)
	zero := int64(0)
	var wins, conflicts int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Put(key, "{}", &zero)
			mu.Lock()
			defer mu.Unlock()
			var conflict *VersionConflict
			switch {
			case err == nil:
				wins++
			case errors.As(err, &conflict):
				conflicts++
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if wins != 1 || conflicts != 19 {
		t.Fatalf("wins=%d conflicts=%d", wins, conflicts)
	}
}

func TestDeleteLeavesATombstoneInTheDigest(t *testing.T) {
	s := open(t)
	if _, err := s.Put(key, "{}", nil); err != nil {
		t.Fatal(err)
	}
	rec, err := s.Delete(key, nil)
	if err != nil || rec.Version != 2 || !rec.Deleted {
		t.Fatalf("Delete = %+v, %v", rec, err)
	}
	if _, err := s.Delete(key, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Delete = %v", err)
	}
	digest, _ := s.Digest()
	want := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if digest[key] != (DigestEntry{2, want}) {
		t.Fatalf("digest = %+v", digest[key])
	}
	if records, _ := s.Scan("request:"); len(records) != 0 {
		t.Fatalf("scan returned a tombstone: %+v", records)
	}
}
