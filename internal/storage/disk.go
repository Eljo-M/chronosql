package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const (
	dbMagic       uint32 = 0x4348524F // "CHRO"
	dbFileVersion uint32 = 1
)

// DiskManager manages fixed 4 KB page I/O against a single database file on disk.
// Page 0 is reserved for the database file header metadata.
type DiskManager struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	numPages uint32
	reads    uint64
	writes   uint64
}

// OpenDiskManager opens or initializes a 4 KB page-backed database file.
func OpenDiskManager(path string) (*DiskManager, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open db file %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	dm := &DiskManager{
		file: f,
		path: path,
	}

	if info.Size() == 0 {
		// Initialize page 0 metadata header.
		var meta [PageSize]byte
		binary.LittleEndian.PutUint32(meta[0:4], dbMagic)
		binary.LittleEndian.PutUint32(meta[4:8], dbFileVersion)
		binary.LittleEndian.PutUint32(meta[8:12], 1) // page 0 allocated
		if _, err := f.WriteAt(meta[:], 0); err != nil {
			f.Close()
			return nil, fmt.Errorf("init meta page: %w", err)
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
		dm.numPages = 1
	} else {
		if info.Size()%PageSize != 0 {
			// Truncate partial trailing page if a crash interrupted page extension.
			aligned := (info.Size() / PageSize) * PageSize
			if aligned < PageSize {
				f.Close()
				return nil, errors.New("corrupted database header page")
			}
			if err := f.Truncate(aligned); err != nil {
				f.Close()
				return nil, err
			}
			dm.numPages = uint32(aligned / PageSize)
		} else {
			dm.numPages = uint32(info.Size() / PageSize)
		}
		var meta [PageSize]byte
		if _, err := f.ReadAt(meta[:], 0); err != nil {
			f.Close()
			return nil, fmt.Errorf("read meta page: %w", err)
		}
		magic := binary.LittleEndian.Uint32(meta[0:4])
		if magic != dbMagic {
			f.Close()
			return nil, fmt.Errorf("invalid database magic: 0x%x", magic)
		}
	}

	return dm, nil
}

// AllocatePage extends the file by one 4 KB page and returns its PageID.
func (dm *DiskManager) AllocatePage() (PageID, error) {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	id := PageID(dm.numPages)
	var zero [PageSize]byte
	off := int64(id) * PageSize
	if _, err := dm.file.WriteAt(zero[:], off); err != nil {
		return InvalidPageID, fmt.Errorf("allocate page %d: %w", id, err)
	}
	dm.numPages++
	dm.writes++

	// Update page count in header.
	var cnt [4]byte
	binary.LittleEndian.PutUint32(cnt[:], dm.numPages)
	if _, err := dm.file.WriteAt(cnt[:], 8); err != nil {
		return InvalidPageID, err
	}
	return id, nil
}

// ReadPage reads the 4 KB page at id into dst.
func (dm *DiskManager) ReadPage(id PageID, dst *[PageSize]byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	if uint32(id) >= dm.numPages {
		return fmt.Errorf("%w: %d >= %d", ErrInvalidPage, id, dm.numPages)
	}
	off := int64(id) * PageSize
	n, err := dm.file.ReadAt(dst[:], off)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read page %d: %w", id, err)
	}
	if n < PageSize {
		for i := n; i < PageSize; i++ {
			dst[i] = 0
		}
	}
	dm.reads++
	return nil
}

// WritePage writes the 4 KB buffer src to disk at page id.
func (dm *DiskManager) WritePage(id PageID, src *[PageSize]byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	off := int64(id) * PageSize
	if _, err := dm.file.WriteAt(src[:], off); err != nil {
		return fmt.Errorf("write page %d: %w", id, err)
	}
	if uint32(id) >= dm.numPages {
		dm.numPages = uint32(id) + 1
	}
	dm.writes++
	return nil
}

// Sync flushes all dirty OS buffers to durable storage.
func (dm *DiskManager) Sync() error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.file.Sync()
}

// NumPages returns the total number of allocated 4 KB pages (including page 0).
func (dm *DiskManager) NumPages() uint32 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.numPages
}

// IOStats returns cumulative physical page reads and writes.
func (dm *DiskManager) IOStats() (reads uint64, writes uint64) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.reads, dm.writes
}

// Close syncs and closes the underlying file.
func (dm *DiskManager) Close() error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.file == nil {
		return nil
	}
	_ = dm.file.Sync()
	err := dm.file.Close()
	dm.file = nil
	return err
}
