package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
)

const (
	// B+Tree page header size (24 bytes):
	// [0:4]   PageID (uint32)
	// [4:12]  LSN (uint64)
	// [12:13] PageType (PageTypeBTreeLeaf or PageTypeBTreeInternal)
	// [13:14] Reserved
	// [14:16] EntryCount (uint16)
	// [16:20] NextLeafPageID (for leaf) / LeftmostChildPageID (for internal)
	// [20:24] Reserved
	btreeHeaderSize = 24

	// Maximum payload bytes per 4 KB B+Tree page before splitting.
	btreeMaxPayload = PageSize - btreeHeaderSize
)

// IndexValue is the payload stored in B+Tree leaf entries.
type IndexValue struct {
	RowID uint64
	RID   RID
}

type leafEntry struct {
	Key   []byte
	Value IndexValue
}

type leafNode struct {
	PageID   PageID
	NextLeaf PageID
	Entries  []leafEntry
}

type internalEntry struct {
	Key   []byte
	Child PageID
}

type internalNode struct {
	PageID        PageID
	LeftmostChild PageID
	Entries       []internalEntry
}

// BPlusTree is a disk-backed, 4 KB page-persisted B+Tree index built over BufferPoolManager.
// Leaf entries are ordered by (Key, RowID), supporting both unique and non-unique secondary indexes,
// point lookups, ordered range scans, node splits, deletes, and persistence across restarts.
type BPlusTree struct {
	mu     sync.RWMutex
	bpm    *BufferPoolManager
	rootID PageID
	height int
}

// NewBPlusTree allocates a new empty B+Tree rooted at a freshly allocated 4 KB leaf page.
func NewBPlusTree(bpm *BufferPoolManager) (*BPlusTree, error) {
	p, err := bpm.NewPage()
	if err != nil {
		return nil, err
	}
	root := &leafNode{
		PageID:   p.ID,
		NextLeaf: InvalidPageID,
	}
	if err := encodeLeafPage(p, root); err != nil {
		_ = bpm.UnpinPage(p.ID, false)
		return nil, err
	}
	rootID := p.ID
	if err := bpm.UnpinPage(rootID, true); err != nil {
		return nil, err
	}
	return &BPlusTree{
		bpm:    bpm,
		rootID: rootID,
		height: 1,
	}, nil
}

// OpenBPlusTree reopens an existing B+Tree from its persisted root PageID.
func OpenBPlusTree(bpm *BufferPoolManager, rootID PageID) (*BPlusTree, error) {
	t := &BPlusTree{
		bpm:    bpm,
		rootID: rootID,
	}
	h, err := t.computeHeight()
	if err != nil {
		return nil, err
	}
	t.height = h
	return t, nil
}

// RootPageID returns the current root PageID (which changes on root split).
func (t *BPlusTree) RootPageID() PageID {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.rootID
}

// Height returns the current depth of the B+Tree (leaf-only tree has height 1).
func (t *BPlusTree) Height() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.height
}

func (t *BPlusTree) computeHeight() (int, error) {
	cur := t.rootID
	h := 1
	for {
		p, err := t.bpm.FetchPage(cur)
		if err != nil {
			return 0, err
		}
		pt := p.Type()
		if pt == PageTypeBTreeLeaf {
			_ = t.bpm.UnpinPage(cur, false)
			return h, nil
		}
		if pt != PageTypeBTreeInternal {
			_ = t.bpm.UnpinPage(cur, false)
			return 0, fmt.Errorf("unexpected B+Tree page type %d on page %d", pt, cur)
		}
		leftChild := PageID(binary.LittleEndian.Uint32(p.Data[16:20]))
		_ = t.bpm.UnpinPage(cur, false)
		cur = leftChild
		h++
	}
}

func compareLeafKey(aKey []byte, aRowID uint64, bKey []byte, bRowID uint64) int {
	if cmp := bytes.Compare(aKey, bKey); cmp != 0 {
		return cmp
	}
	if aRowID < bRowID {
		return -1
	}
	if aRowID > bRowID {
		return 1
	}
	return 0
}

func leafEntrySize(e leafEntry) int {
	// [KeyLen:2][Key][RowID:8][PageID:4][SlotID:2]
	return 2 + len(e.Key) + 14
}

func internalEntrySize(e internalEntry) int {
	// [KeyLen:2][Key][ChildPageID:4]
	return 2 + len(e.Key) + 4
}

func leafPayloadSize(entries []leafEntry) int {
	total := 0
	for _, e := range entries {
		total += leafEntrySize(e)
	}
	return total
}

func internalPayloadSize(entries []internalEntry) int {
	total := 0
	for _, e := range entries {
		total += internalEntrySize(e)
	}
	return total
}

func encodeLeafPage(p *Page, node *leafNode) error {
	if leafPayloadSize(node.Entries) > btreeMaxPayload {
		return errors.New("leaf node exceeds 4 KB page capacity")
	}
	binary.LittleEndian.PutUint32(p.Data[0:4], uint32(node.PageID))
	p.Data[12] = byte(PageTypeBTreeLeaf)
	binary.LittleEndian.PutUint16(p.Data[14:16], uint16(len(node.Entries)))
	binary.LittleEndian.PutUint32(p.Data[16:20], uint32(node.NextLeaf))
	off := btreeHeaderSize
	for _, e := range node.Entries {
		binary.LittleEndian.PutUint16(p.Data[off:off+2], uint16(len(e.Key)))
		off += 2
		copy(p.Data[off:off+len(e.Key)], e.Key)
		off += len(e.Key)
		binary.LittleEndian.PutUint64(p.Data[off:off+8], e.Value.RowID)
		off += 8
		binary.LittleEndian.PutUint32(p.Data[off:off+4], uint32(e.Value.RID.PageID))
		off += 4
		binary.LittleEndian.PutUint16(p.Data[off:off+2], uint16(e.Value.RID.SlotID))
		off += 2
	}
	p.Dirty = true
	return nil
}

func decodeLeafPage(p *Page) (*leafNode, error) {
	if p.Type() != PageTypeBTreeLeaf {
		return nil, fmt.Errorf("page %d is not a B+Tree leaf (type=%d)", p.ID, p.Type())
	}
	cnt := int(binary.LittleEndian.Uint16(p.Data[14:16]))
	nextLeaf := PageID(binary.LittleEndian.Uint32(p.Data[16:20]))
	entries := make([]leafEntry, cnt)
	off := btreeHeaderSize
	for i := 0; i < cnt; i++ {
		if off+2 > PageSize {
			return nil, errors.New("corrupted leaf key length")
		}
		klen := int(binary.LittleEndian.Uint16(p.Data[off : off+2]))
		off += 2
		if off+klen+14 > PageSize {
			return nil, errors.New("corrupted leaf entry")
		}
		k := make([]byte, klen)
		copy(k, p.Data[off:off+klen])
		off += klen
		rowID := binary.LittleEndian.Uint64(p.Data[off : off+8])
		off += 8
		pid := PageID(binary.LittleEndian.Uint32(p.Data[off : off+4]))
		off += 4
		sid := SlotID(binary.LittleEndian.Uint16(p.Data[off : off+2]))
		off += 2
		entries[i] = leafEntry{
			Key:   k,
			Value: IndexValue{RowID: rowID, RID: RID{PageID: pid, SlotID: sid}},
		}
	}
	return &leafNode{
		PageID:   p.ID,
		NextLeaf: nextLeaf,
		Entries:  entries,
	}, nil
}

func encodeInternalPage(p *Page, node *internalNode) error {
	if internalPayloadSize(node.Entries) > btreeMaxPayload {
		return errors.New("internal node exceeds 4 KB page capacity")
	}
	binary.LittleEndian.PutUint32(p.Data[0:4], uint32(node.PageID))
	p.Data[12] = byte(PageTypeBTreeInternal)
	binary.LittleEndian.PutUint16(p.Data[14:16], uint16(len(node.Entries)))
	binary.LittleEndian.PutUint32(p.Data[16:20], uint32(node.LeftmostChild))
	off := btreeHeaderSize
	for _, e := range node.Entries {
		binary.LittleEndian.PutUint16(p.Data[off:off+2], uint16(len(e.Key)))
		off += 2
		copy(p.Data[off:off+len(e.Key)], e.Key)
		off += len(e.Key)
		binary.LittleEndian.PutUint32(p.Data[off:off+4], uint32(e.Child))
		off += 4
	}
	p.Dirty = true
	return nil
}

func decodeInternalPage(p *Page) (*internalNode, error) {
	if p.Type() != PageTypeBTreeInternal {
		return nil, fmt.Errorf("page %d is not a B+Tree internal node (type=%d)", p.ID, p.Type())
	}
	cnt := int(binary.LittleEndian.Uint16(p.Data[14:16]))
	leftmost := PageID(binary.LittleEndian.Uint32(p.Data[16:20]))
	entries := make([]internalEntry, cnt)
	off := btreeHeaderSize
	for i := 0; i < cnt; i++ {
		if off+2 > PageSize {
			return nil, errors.New("corrupted internal key length")
		}
		klen := int(binary.LittleEndian.Uint16(p.Data[off : off+2]))
		off += 2
		if off+klen+4 > PageSize {
			return nil, errors.New("corrupted internal entry")
		}
		k := make([]byte, klen)
		copy(k, p.Data[off:off+klen])
		off += klen
		child := PageID(binary.LittleEndian.Uint32(p.Data[off : off+4]))
		off += 4
		entries[i] = internalEntry{Key: k, Child: child}
	}
	return &internalNode{
		PageID:        p.ID,
		LeftmostChild: leftmost,
		Entries:       entries,
	}, nil
}

// findChild returns the child PageID to descend into for target key.
// For duplicate separator keys, descending into the leftmost child where key <= sep
// ensures range scans and duplicate-key searches never miss earlier matching entries.
func (n *internalNode) findChildForSearch(key []byte) PageID {
	idx := sort.Search(len(n.Entries), func(i int) bool {
		return bytes.Compare(key, n.Entries[i].Key) <= 0
	})
	if idx == 0 {
		return n.LeftmostChild
	}
	return n.Entries[idx-1].Child
}

// findChildForInsert routes strictly right when key >= separator key, keeping splits balanced.
func (n *internalNode) findChildForInsert(key []byte) PageID {
	idx := sort.Search(len(n.Entries), func(i int) bool {
		return bytes.Compare(key, n.Entries[i].Key) < 0
	})
	if idx == 0 {
		return n.LeftmostChild
	}
	return n.Entries[idx-1].Child
}

// Insert inserts (key, val) into the B+Tree, splitting leaf/internal/root pages as needed.
func (t *BPlusTree) Insert(key []byte, val IndexValue) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	kCopy := make([]byte, len(key))
	copy(kCopy, key)

	splitKey, newRightID, didSplit, err := t.insertRecursive(t.rootID, kCopy, val)
	if err != nil {
		return err
	}
	if !didSplit {
		return nil
	}

	// Root split: allocate a new root internal node.
	newRootPage, err := t.bpm.NewPage()
	if err != nil {
		return err
	}
	newRoot := &internalNode{
		PageID:        newRootPage.ID,
		LeftmostChild: t.rootID,
		Entries:       []internalEntry{{Key: splitKey, Child: newRightID}},
	}
	if err := encodeInternalPage(newRootPage, newRoot); err != nil {
		_ = t.bpm.UnpinPage(newRootPage.ID, false)
		return err
	}
	newRootID := newRootPage.ID
	if err := t.bpm.UnpinPage(newRootID, true); err != nil {
		return err
	}
	t.rootID = newRootID
	t.height++
	return nil
}

func (t *BPlusTree) insertRecursive(pageID PageID, key []byte, val IndexValue) ([]byte, PageID, bool, error) {
	p, err := t.bpm.FetchPage(pageID)
	if err != nil {
		return nil, InvalidPageID, false, err
	}
	pt := p.Type()

	if pt == PageTypeBTreeLeaf {
		leaf, err := decodeLeafPage(p)
		if err != nil {
			_ = t.bpm.UnpinPage(pageID, false)
			return nil, InvalidPageID, false, err
		}

		idx := sort.Search(len(leaf.Entries), func(i int) bool {
			return compareLeafKey(leaf.Entries[i].Key, leaf.Entries[i].Value.RowID, key, val.RowID) >= 0
		})
		if idx < len(leaf.Entries) && compareLeafKey(leaf.Entries[idx].Key, leaf.Entries[idx].Value.RowID, key, val.RowID) == 0 {
			// Update existing entry's RID in place.
			leaf.Entries[idx].Value = val
		} else {
			leaf.Entries = append(leaf.Entries, leafEntry{})
			copy(leaf.Entries[idx+1:], leaf.Entries[idx:])
			leaf.Entries[idx] = leafEntry{Key: key, Value: val}
		}

		if leafPayloadSize(leaf.Entries) <= btreeMaxPayload {
			if err := encodeLeafPage(p, leaf); err != nil {
				_ = t.bpm.UnpinPage(pageID, false)
				return nil, InvalidPageID, false, err
			}
			_ = t.bpm.UnpinPage(pageID, true)
			return nil, InvalidPageID, false, nil
		}

		// Split leaf node evenly by entry count (ensuring both halves fit in 4 KB).
		mid := len(leaf.Entries) / 2
		rightPage, err := t.bpm.NewPage()
		if err != nil {
			_ = t.bpm.UnpinPage(pageID, false)
			return nil, InvalidPageID, false, err
		}

		rightEntries := make([]leafEntry, len(leaf.Entries)-mid)
		copy(rightEntries, leaf.Entries[mid:])
		leftEntries := leaf.Entries[:mid]

		rightNode := &leafNode{
			PageID:   rightPage.ID,
			NextLeaf: leaf.NextLeaf,
			Entries:  rightEntries,
		}
		leaf.Entries = leftEntries
		leaf.NextLeaf = rightPage.ID

		if err := encodeLeafPage(p, leaf); err != nil {
			_ = t.bpm.UnpinPage(rightPage.ID, false)
			_ = t.bpm.UnpinPage(pageID, false)
			return nil, InvalidPageID, false, err
		}
		if err := encodeLeafPage(rightPage, rightNode); err != nil {
			_ = t.bpm.UnpinPage(rightPage.ID, false)
			_ = t.bpm.UnpinPage(pageID, true)
			return nil, InvalidPageID, false, err
		}

		sepKey := make([]byte, len(rightNode.Entries[0].Key))
		copy(sepKey, rightNode.Entries[0].Key)
		rightID := rightPage.ID

		_ = t.bpm.UnpinPage(rightID, true)
		_ = t.bpm.UnpinPage(pageID, true)
		return sepKey, rightID, true, nil
	}

	// Internal node.
	node, err := decodeInternalPage(p)
	_ = t.bpm.UnpinPage(pageID, false)
	if err != nil {
		return nil, InvalidPageID, false, err
	}

	childID := node.findChildForInsert(key)
	splitKey, newChildID, didSplit, err := t.insertRecursive(childID, key, val)
	if err != nil || !didSplit {
		return nil, InvalidPageID, false, err
	}

	// Re-fetch internal page to insert the promoted separator.
	p, err = t.bpm.FetchPage(pageID)
	if err != nil {
		return nil, InvalidPageID, false, err
	}
	node, err = decodeInternalPage(p)
	if err != nil {
		_ = t.bpm.UnpinPage(pageID, false)
		return nil, InvalidPageID, false, err
	}

	// Find where childID sits so we insert immediately after it (handles duplicate separator keys cleanly).
	insertIdx := 0
	if node.LeftmostChild != childID {
		found := false
		for i, e := range node.Entries {
			if e.Child == childID {
				insertIdx = i + 1
				found = true
				break
			}
		}
		if !found {
			insertIdx = sort.Search(len(node.Entries), func(i int) bool {
				return bytes.Compare(node.Entries[i].Key, splitKey) > 0
			})
		}
	}

	node.Entries = append(node.Entries, internalEntry{})
	copy(node.Entries[insertIdx+1:], node.Entries[insertIdx:])
	node.Entries[insertIdx] = internalEntry{Key: splitKey, Child: newChildID}

	if internalPayloadSize(node.Entries) <= btreeMaxPayload {
		if err := encodeInternalPage(p, node); err != nil {
			_ = t.bpm.UnpinPage(pageID, false)
			return nil, InvalidPageID, false, err
		}
		_ = t.bpm.UnpinPage(pageID, true)
		return nil, InvalidPageID, false, nil
	}

	// Split internal node: promote middle key to parent.
	mid := len(node.Entries) / 2
	promotedKey := make([]byte, len(node.Entries[mid].Key))
	copy(promotedKey, node.Entries[mid].Key)

	rightPage, err := t.bpm.NewPage()
	if err != nil {
		_ = t.bpm.UnpinPage(pageID, false)
		return nil, InvalidPageID, false, err
	}
	rightNode := &internalNode{
		PageID:        rightPage.ID,
		LeftmostChild: node.Entries[mid].Child,
		Entries:       make([]internalEntry, len(node.Entries)-mid-1),
	}
	copy(rightNode.Entries, node.Entries[mid+1:])
	node.Entries = node.Entries[:mid]

	if err := encodeInternalPage(p, node); err != nil {
		_ = t.bpm.UnpinPage(rightPage.ID, false)
		_ = t.bpm.UnpinPage(pageID, false)
		return nil, InvalidPageID, false, err
	}
	if err := encodeInternalPage(rightPage, rightNode); err != nil {
		_ = t.bpm.UnpinPage(rightPage.ID, false)
		_ = t.bpm.UnpinPage(pageID, true)
		return nil, InvalidPageID, false, err
	}
	rightID := rightPage.ID
	_ = t.bpm.UnpinPage(rightID, true)
	_ = t.bpm.UnpinPage(pageID, true)
	return promotedKey, rightID, true, nil
}

// Delete removes the entry matching (key, rowID) from the leaf page if present.
func (t *BPlusTree) Delete(key []byte, rowID uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	leafID, err := t.findLeafPage(key)
	if err != nil {
		return err
	}
	for leafID != InvalidPageID {
		p, err := t.bpm.FetchPage(leafID)
		if err != nil {
			return err
		}
		leaf, err := decodeLeafPage(p)
		if err != nil {
			_ = t.bpm.UnpinPage(leafID, false)
			return err
		}

		idx := sort.Search(len(leaf.Entries), func(i int) bool {
			return compareLeafKey(leaf.Entries[i].Key, leaf.Entries[i].Value.RowID, key, rowID) >= 0
		})
		if idx < len(leaf.Entries) && compareLeafKey(leaf.Entries[idx].Key, leaf.Entries[idx].Value.RowID, key, rowID) == 0 {
			leaf.Entries = append(leaf.Entries[:idx], leaf.Entries[idx+1:]...)
			if err := encodeLeafPage(p, leaf); err != nil {
				_ = t.bpm.UnpinPage(leafID, false)
				return err
			}
			_ = t.bpm.UnpinPage(leafID, true)
			return nil
		}
		// If last key in leaf is already greater than target key, stop searching.
		if len(leaf.Entries) > 0 && bytes.Compare(leaf.Entries[len(leaf.Entries)-1].Key, key) > 0 {
			_ = t.bpm.UnpinPage(leafID, false)
			return nil
		}
		next := leaf.NextLeaf
		_ = t.bpm.UnpinPage(leafID, false)
		leafID = next
	}
	return nil
}

func (t *BPlusTree) findLeafPage(key []byte) (PageID, error) {
	cur := t.rootID
	for {
		p, err := t.bpm.FetchPage(cur)
		if err != nil {
			return InvalidPageID, err
		}
		if p.Type() == PageTypeBTreeLeaf {
			_ = t.bpm.UnpinPage(cur, false)
			return cur, nil
		}
		node, err := decodeInternalPage(p)
		_ = t.bpm.UnpinPage(cur, false)
		if err != nil {
			return InvalidPageID, err
		}
		if key == nil {
			cur = node.LeftmostChild
		} else {
			cur = node.findChildForSearch(key)
		}
	}
}

// Search returns all IndexValues whose key equals target key.
func (t *BPlusTree) Search(key []byte) ([]IndexValue, error) {
	return t.RangeScan(key, true, key, true)
}

// RangeScan returns all IndexValues with keys in [minKey, maxKey] (respecting inclusivity).
// Passing nil for minKey or maxKey makes that bound unbounded.
func (t *BPlusTree) RangeScan(minKey []byte, includeMin bool, maxKey []byte, includeMax bool) ([]IndexValue, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	leafID, err := t.findLeafPage(minKey)
	if err != nil {
		return nil, err
	}

	var results []IndexValue
	for leafID != InvalidPageID {
		p, err := t.bpm.FetchPage(leafID)
		if err != nil {
			return nil, err
		}
		leaf, err := decodeLeafPage(p)
		_ = t.bpm.UnpinPage(leafID, false)
		if err != nil {
			return nil, err
		}
		next := leaf.NextLeaf

		startIdx := 0
		if minKey != nil {
			startIdx = sort.Search(len(leaf.Entries), func(i int) bool {
				cmp := bytes.Compare(leaf.Entries[i].Key, minKey)
				if includeMin {
					return cmp >= 0
				}
				return cmp > 0
			})
		}

		for i := startIdx; i < len(leaf.Entries); i++ {
			e := leaf.Entries[i]
			if maxKey != nil {
				cmp := bytes.Compare(e.Key, maxKey)
				if (includeMax && cmp > 0) || (!includeMax && cmp >= 0) {
					return results, nil
				}
			}
			results = append(results, e.Value)
		}
		leafID = next
	}
	return results, nil
}

// Validate checks B+Tree structural invariants: balanced leaf depth, sorted keys,
// separator consistency, and leaf chain continuity.
func (t *BPlusTree) Validate() (int, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	expectedLeafDepth := -1
	var leafOrder []PageID

	var walk func(pid PageID, depth int, minBound, maxBound []byte) error
	walk = func(pid PageID, depth int, minBound, maxBound []byte) error {
		p, err := t.bpm.FetchPage(pid)
		if err != nil {
			return err
		}
		pt := p.Type()
		if pt == PageTypeBTreeLeaf {
			leaf, err := decodeLeafPage(p)
			_ = t.bpm.UnpinPage(pid, false)
			if err != nil {
				return err
			}
			if expectedLeafDepth == -1 {
				expectedLeafDepth = depth
			} else if depth != expectedLeafDepth {
				return fmt.Errorf("unbalanced B+Tree: leaf %d at depth %d, expected %d", pid, depth, expectedLeafDepth)
			}
			for i := 1; i < len(leaf.Entries); i++ {
				if compareLeafKey(leaf.Entries[i-1].Key, leaf.Entries[i-1].Value.RowID, leaf.Entries[i].Key, leaf.Entries[i].Value.RowID) > 0 {
					return fmt.Errorf("unsorted entries in leaf %d at index %d", pid, i)
				}
			}
			for _, e := range leaf.Entries {
				if minBound != nil && bytes.Compare(e.Key, minBound) < 0 {
					return fmt.Errorf("leaf %d key violates lower separator bound", pid)
				}
				if maxBound != nil && bytes.Compare(e.Key, maxBound) > 0 {
					return fmt.Errorf("leaf %d key violates upper separator bound", pid)
				}
			}
			leafOrder = append(leafOrder, pid)
			return nil
		}

		node, err := decodeInternalPage(p)
		_ = t.bpm.UnpinPage(pid, false)
		if err != nil {
			return err
		}
		for i := 1; i < len(node.Entries); i++ {
			if bytes.Compare(node.Entries[i-1].Key, node.Entries[i].Key) > 0 {
				return fmt.Errorf("unsorted separators in internal page %d", pid)
			}
		}

		var firstMax []byte
		if len(node.Entries) > 0 {
			firstMax = node.Entries[0].Key
		} else {
			firstMax = maxBound
		}
		if err := walk(node.LeftmostChild, depth+1, minBound, firstMax); err != nil {
			return err
		}
		for i, e := range node.Entries {
			var nextMax []byte
			if i+1 < len(node.Entries) {
				nextMax = node.Entries[i+1].Key
			} else {
				nextMax = maxBound
			}
			if err := walk(e.Child, depth+1, e.Key, nextMax); err != nil {
				return err
			}
		}
		return nil
	}

	if err := walk(t.rootID, 1, nil, nil); err != nil {
		return 0, err
	}

	// Verify leaf chain pointers match in-order traversal and count entries.
	totalEntries := 0
	for i, lid := range leafOrder {
		p, err := t.bpm.FetchPage(lid)
		if err != nil {
			return 0, err
		}
		leaf, err := decodeLeafPage(p)
		_ = t.bpm.UnpinPage(lid, false)
		if err != nil {
			return 0, err
		}
		totalEntries += len(leaf.Entries)
		expectedNext := InvalidPageID
		if i+1 < len(leafOrder) {
			expectedNext = leafOrder[i+1]
		}
		if leaf.NextLeaf != expectedNext {
			return 0, fmt.Errorf("leaf %d NextLeaf=%d, expected %d", lid, leaf.NextLeaf, expectedNext)
		}
	}
	return totalEntries, nil
}
