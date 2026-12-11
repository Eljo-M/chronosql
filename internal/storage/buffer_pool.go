package storage

import (
	"errors"
	"sync"
)

var (
	ErrBufferPoolFull = errors.New("buffer pool full: all frames are pinned")
)

// BufferPoolStats tracks runtime cache efficiency and I/O behavior.
type BufferPoolStats struct {
	PoolSize  int
	K         int
	Hits      uint64
	Misses    uint64
	Evictions uint64
	Flushes   uint64
	PinnedNow int
	DirtyNow  int
}

func (s BufferPoolStats) HitRate() float64 {
	total := s.Hits + s.Misses
	if total == 0 {
		return 0
	}
	return float64(s.Hits) / float64(total)
}

type frameMeta struct {
	page        Page
	inUse       bool
	evictable   bool
	accessTimes []uint64 // ring of up to K most recent logical timestamps
}

// BufferPoolManager manages an in-memory pool of 4 KB pages using an LRU-K
// replacement policy (default K=2) to resist sequential scan pollution.
type BufferPoolManager struct {
	mu        sync.Mutex
	disk      *DiskManager
	poolSize  int
	k         int
	clock     uint64
	frames    []frameMeta
	pageTable map[PageID]int
	freeList  []int

	hits      uint64
	misses    uint64
	evictions uint64
	flushes   uint64
}

// NewBufferPoolManager creates a buffer pool of poolSize 4 KB frames with LRU-K replacement.
func NewBufferPoolManager(disk *DiskManager, poolSize int, k int) *BufferPoolManager {
	if poolSize < 4 {
		poolSize = 4
	}
	if k < 1 {
		k = 2
	}
	frames := make([]frameMeta, poolSize)
	freeList := make([]int, poolSize)
	for i := 0; i < poolSize; i++ {
		freeList[i] = i
		frames[i].accessTimes = make([]uint64, 0, k)
	}
	return &BufferPoolManager{
		disk:      disk,
		poolSize:  poolSize,
		k:         k,
		frames:    frames,
		pageTable: make(map[PageID]int, poolSize),
		freeList:  freeList,
	}
}

func (bpm *BufferPoolManager) recordAccess(frameID int) {
	bpm.clock++
	hist := bpm.frames[frameID].accessTimes
	if len(hist) < bpm.k {
		bpm.frames[frameID].accessTimes = append(hist, bpm.clock)
	} else {
		copy(hist, hist[1:])
		hist[bpm.k-1] = bpm.clock
	}
}

// selectVictim picks an evictable (unpinned) frame using the LRU-K algorithm:
//  1. Frames with fewer than K accesses have backward K-distance = +infinity;
//     among those, evict the one with the earliest first access (FIFO / cold scan resistance).
//  2. Otherwise, evict the frame with the largest backward K-distance (smallest K-th most recent timestamp).
func (bpm *BufferPoolManager) selectVictim() (int, bool) {
	victimInf := -1
	var earliestInf uint64 = ^uint64(0)

	victimK := -1
	var earliestK uint64 = ^uint64(0)

	for i := range bpm.frames {
		f := &bpm.frames[i]
		if !f.inUse || !f.evictable || f.page.PinCount > 0 {
			continue
		}
		if len(f.accessTimes) < bpm.k {
			var first uint64
			if len(f.accessTimes) > 0 {
				first = f.accessTimes[0]
			}
			if victimInf == -1 || first < earliestInf {
				victimInf = i
				earliestInf = first
			}
		} else {
			kth := f.accessTimes[0]
			if victimK == -1 || kth < earliestK {
				victimK = i
				earliestK = kth
			}
		}
	}

	if victimInf != -1 {
		return victimInf, true
	}
	if victimK != -1 {
		return victimK, true
	}
	return -1, false
}

func (bpm *BufferPoolManager) acquireFrame() (int, error) {
	if len(bpm.freeList) > 0 {
		fid := bpm.freeList[len(bpm.freeList)-1]
		bpm.freeList = bpm.freeList[:len(bpm.freeList)-1]
		return fid, nil
	}

	fid, ok := bpm.selectVictim()
	if !ok {
		return -1, ErrBufferPoolFull
	}

	victim := &bpm.frames[fid]
	if victim.page.Dirty {
		if err := bpm.disk.WritePage(victim.page.ID, &victim.page.Data); err != nil {
			return -1, err
		}
		victim.page.Dirty = false
		bpm.flushes++
	}
	delete(bpm.pageTable, victim.page.ID)
	victim.inUse = false
	victim.evictable = false
	victim.accessTimes = victim.accessTimes[:0]
	bpm.evictions++
	return fid, nil
}

// FetchPage pins and returns the requested 4 KB page, loading from disk on cache miss.
func (bpm *BufferPoolManager) FetchPage(id PageID) (*Page, error) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	if fid, ok := bpm.pageTable[id]; ok {
		f := &bpm.frames[fid]
		f.page.PinCount++
		f.evictable = false
		bpm.recordAccess(fid)
		bpm.hits++
		return &f.page, nil
	}

	bpm.misses++
	fid, err := bpm.acquireFrame()
	if err != nil {
		return nil, err
	}

	f := &bpm.frames[fid]
	if err := bpm.disk.ReadPage(id, &f.page.Data); err != nil {
		bpm.freeList = append(bpm.freeList, fid)
		return nil, err
	}
	f.page.ID = id
	f.page.PinCount = 1
	f.page.Dirty = false
	f.inUse = true
	f.evictable = false
	f.accessTimes = f.accessTimes[:0]
	bpm.recordAccess(fid)
	bpm.pageTable[id] = fid
	return &f.page, nil
}

// NewPage allocates a fresh 4 KB page on disk, pins it in the buffer pool, and returns it.
func (bpm *BufferPoolManager) NewPage() (*Page, error) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	fid, err := bpm.acquireFrame()
	if err != nil {
		return nil, err
	}

	id, err := bpm.disk.AllocatePage()
	if err != nil {
		bpm.freeList = append(bpm.freeList, fid)
		return nil, err
	}

	f := &bpm.frames[fid]
	for i := range f.page.Data {
		f.page.Data[i] = 0
	}
	f.page.ID = id
	f.page.PinCount = 1
	f.page.Dirty = true
	f.inUse = true
	f.evictable = false
	f.accessTimes = f.accessTimes[:0]
	bpm.recordAccess(fid)
	bpm.pageTable[id] = fid
	return &f.page, nil
}

// UnpinPage decrements the pin count for id and marks it dirty if modified.
func (bpm *BufferPoolManager) UnpinPage(id PageID, isDirty bool) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	fid, ok := bpm.pageTable[id]
	if !ok {
		return nil
	}
	f := &bpm.frames[fid]
	if isDirty {
		f.page.Dirty = true
	}
	if f.page.PinCount > 0 {
		f.page.PinCount--
	}
	if f.page.PinCount == 0 {
		f.evictable = true
	}
	return nil
}

// FlushPage writes a single page to disk if present in the buffer pool.
func (bpm *BufferPoolManager) FlushPage(id PageID) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	fid, ok := bpm.pageTable[id]
	if !ok {
		return nil
	}
	f := &bpm.frames[fid]
	if err := bpm.disk.WritePage(f.page.ID, &f.page.Data); err != nil {
		return err
	}
	f.page.Dirty = false
	bpm.flushes++
	return nil
}

// FlushAll writes all dirty pages in the buffer pool to disk and syncs the file.
func (bpm *BufferPoolManager) FlushAll() error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	for i := range bpm.frames {
		f := &bpm.frames[i]
		if f.inUse && f.page.Dirty {
			if err := bpm.disk.WritePage(f.page.ID, &f.page.Data); err != nil {
				return err
			}
			f.page.Dirty = false
			bpm.flushes++
		}
	}
	return bpm.disk.Sync()
}

// Stats returns a snapshot of buffer pool metrics.
func (bpm *BufferPoolManager) Stats() BufferPoolStats {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	pinned := 0
	dirty := 0
	for i := range bpm.frames {
		f := &bpm.frames[i]
		if !f.inUse {
			continue
		}
		if f.page.PinCount > 0 {
			pinned++
		}
		if f.page.Dirty {
			dirty++
		}
	}
	return BufferPoolStats{
		PoolSize:  bpm.poolSize,
		K:         bpm.k,
		Hits:      bpm.hits,
		Misses:    bpm.misses,
		Evictions: bpm.evictions,
		Flushes:   bpm.flushes,
		PinnedNow: pinned,
		DirtyNow:  dirty,
	}
}
