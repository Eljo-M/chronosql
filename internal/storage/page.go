package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// PageSize is the fixed 4 KB page size used by the disk manager, buffer pool, and B+Tree.
	PageSize = 4096

	// InvalidPageID represents a null page pointer.
	InvalidPageID PageID = 0

	// SlottedPageHeaderSize is the fixed header size at the start of every slotted page.
	// Layout:
	// [0:4]   PageID (uint32)
	// [4:12]  LSN (uint64)
	// [12:13] PageType (uint8)
	// [13:14] Reserved (uint8)
	// [14:16] SlotCount (uint16)
	// [16:18] FreeSpaceStart (uint16) - end of slot directory
	// [18:20] FreeSpaceEnd (uint16)   - start of lowest tuple payload
	// [20:24] NextPageID (uint32)
	SlottedPageHeaderSize = 24

	// SlotEntrySize is the size of each slot directory entry: [Offset:2][Length:2].
	SlotEntrySize = 4

	// DeletedSlotOffset marks a tombstoned slot.
	DeletedSlotOffset uint16 = 0xFFFF
)

// PageID uniquely identifies a 4 KB page within a database file.
type PageID uint32

// SlotID identifies a tuple slot within a slotted page.
type SlotID uint16

// RID (Record Identifier) uniquely addresses a tuple on disk.
type RID struct {
	PageID PageID
	SlotID SlotID
}

func (r RID) String() string {
	return fmt.Sprintf("(%d:%d)", r.PageID, r.SlotID)
}

// PageType identifies the structural role of a 4 KB page.
type PageType uint8

const (
	PageTypeMeta PageType = iota
	PageTypeHeap
	PageTypeBTreeInternal
	PageTypeBTreeLeaf
)

var (
	ErrPageFull      = errors.New("slotted page has insufficient free space")
	ErrSlotNotFound  = errors.New("slot does not exist or was deleted")
	ErrInvalidPage   = errors.New("invalid page ID")
	ErrTupleTooLarge = errors.New("tuple exceeds maximum page payload capacity")
)

// Page is an in-memory 4 KB page buffer managed by the BufferPoolManager.
type Page struct {
	ID       PageID
	Data     [PageSize]byte
	PinCount int
	Dirty    bool
}

// LSN returns the PageLSN stored in the standard header bytes [4:12].
func (p *Page) LSN() uint64 {
	return binary.LittleEndian.Uint64(p.Data[4:12])
}

// SetLSN updates the PageLSN in header bytes [4:12].
func (p *Page) SetLSN(lsn uint64) {
	binary.LittleEndian.PutUint64(p.Data[4:12], lsn)
}

// Type returns the PageType byte at offset 12.
func (p *Page) Type() PageType {
	return PageType(p.Data[12])
}

// InitSlottedPage initializes a 4 KB page as an empty heap slotted page.
func InitSlottedPage(p *Page, id PageID, pageType PageType) {
	p.ID = id
	for i := range p.Data {
		p.Data[i] = 0
	}
	binary.LittleEndian.PutUint32(p.Data[0:4], uint32(id))
	binary.LittleEndian.PutUint64(p.Data[4:12], 0)
	p.Data[12] = byte(pageType)
	binary.LittleEndian.PutUint16(p.Data[14:16], 0)
	binary.LittleEndian.PutUint16(p.Data[16:18], SlottedPageHeaderSize)
	binary.LittleEndian.PutUint16(p.Data[18:20], PageSize)
	binary.LittleEndian.PutUint32(p.Data[20:24], uint32(InvalidPageID))
	p.Dirty = true
}

func (p *Page) SlotCount() uint16 {
	return binary.LittleEndian.Uint16(p.Data[14:16])
}

func (p *Page) setSlotCount(n uint16) {
	binary.LittleEndian.PutUint16(p.Data[14:16], n)
}

func (p *Page) FreeSpaceStart() uint16 {
	return binary.LittleEndian.Uint16(p.Data[16:18])
}

func (p *Page) setFreeSpaceStart(v uint16) {
	binary.LittleEndian.PutUint16(p.Data[16:18], v)
}

func (p *Page) FreeSpaceEnd() uint16 {
	return binary.LittleEndian.Uint16(p.Data[18:20])
}

func (p *Page) setFreeSpaceEnd(v uint16) {
	binary.LittleEndian.PutUint16(p.Data[18:20], v)
}

func (p *Page) NextPageID() PageID {
	return PageID(binary.LittleEndian.Uint32(p.Data[20:24]))
}

func (p *Page) SetNextPageID(next PageID) {
	binary.LittleEndian.PutUint32(p.Data[20:24], uint32(next))
	p.Dirty = true
}

func (p *Page) slotEntryPos(slot SlotID) int {
	return SlottedPageHeaderSize + int(slot)*SlotEntrySize
}

func (p *Page) getSlot(slot SlotID) (offset uint16, length uint16) {
	pos := p.slotEntryPos(slot)
	offset = binary.LittleEndian.Uint16(p.Data[pos : pos+2])
	length = binary.LittleEndian.Uint16(p.Data[pos+2 : pos+4])
	return offset, length
}

func (p *Page) setSlot(slot SlotID, offset uint16, length uint16) {
	pos := p.slotEntryPos(slot)
	binary.LittleEndian.PutUint16(p.Data[pos:pos+2], offset)
	binary.LittleEndian.PutUint16(p.Data[pos+2:pos+4], length)
}

// ContiguousFreeSpace returns the contiguous space between the slot directory and tuple data.
func (p *Page) ContiguousFreeSpace() int {
	start := int(p.FreeSpaceStart())
	end := int(p.FreeSpaceEnd())
	if end <= start {
		return 0
	}
	return end - start
}

// InsertTuple inserts a tuple into the slotted page and returns its SlotID.
// If fragmented space exists from previous deletes/updates, Compact is attempted automatically.
func (p *Page) InsertTuple(tuple []byte) (SlotID, error) {
	tlen := len(tuple)
	if tlen > PageSize-SlottedPageHeaderSize-SlotEntrySize {
		return 0, ErrTupleTooLarge
	}

	// Look for a reusable tombstoned slot first.
	slotCount := p.SlotCount()
	reuseSlot := -1
	for i := uint16(0); i < slotCount; i++ {
		off, _ := p.getSlot(SlotID(i))
		if off == DeletedSlotOffset {
			reuseSlot = int(i)
			break
		}
	}

	needed := tlen
	if reuseSlot < 0 {
		needed += SlotEntrySize
	}

	if p.ContiguousFreeSpace() < needed {
		p.Compact()
		if p.ContiguousFreeSpace() < needed {
			return 0, ErrPageFull
		}
	}

	newEnd := int(p.FreeSpaceEnd()) - tlen
	copy(p.Data[newEnd:newEnd+tlen], tuple)
	p.setFreeSpaceEnd(uint16(newEnd))

	var sid SlotID
	if reuseSlot >= 0 {
		sid = SlotID(reuseSlot)
	} else {
		sid = SlotID(slotCount)
		p.setSlotCount(slotCount + 1)
		p.setFreeSpaceStart(p.FreeSpaceStart() + SlotEntrySize)
	}
	p.setSlot(sid, uint16(newEnd), uint16(tlen))
	p.Dirty = true
	return sid, nil
}

// GetTuple returns a copy of the tuple stored at slot.
func (p *Page) GetTuple(slot SlotID) ([]byte, error) {
	if uint16(slot) >= p.SlotCount() {
		return nil, ErrSlotNotFound
	}
	off, length := p.getSlot(slot)
	if off == DeletedSlotOffset {
		return nil, ErrSlotNotFound
	}
	if int(off)+int(length) > PageSize {
		return nil, ErrSlotNotFound
	}
	out := make([]byte, length)
	copy(out, p.Data[off:off+length])
	return out, nil
}

// UpdateTuple updates the tuple stored at slot in place or relocates it within the same page.
func (p *Page) UpdateTuple(slot SlotID, tuple []byte) error {
	if len(tuple) > PageSize-SlottedPageHeaderSize-SlotEntrySize {
		return ErrTupleTooLarge
	}
	if uint16(slot) >= p.SlotCount() {
		return ErrSlotNotFound
	}
	off, oldLen := p.getSlot(slot)
	if off == DeletedSlotOffset {
		return ErrSlotNotFound
	}
	if len(tuple) <= int(oldLen) {
		copy(p.Data[off:int(off)+len(tuple)], tuple)
		p.setSlot(slot, off, uint16(len(tuple)))
		p.Dirty = true
		return nil
	}
	// Check total reclaimable capacity before mutating or compacting so a failed update
	// never corrupts the existing tuple payload.
	if p.ContiguousFreeSpace() < len(tuple) {
		otherLiveBytes := 0
		slotCount := p.SlotCount()
		for i := uint16(0); i < slotCount; i++ {
			if SlotID(i) == slot {
				continue
			}
			sOff, sLen := p.getSlot(SlotID(i))
			if sOff != DeletedSlotOffset {
				otherLiveBytes += int(sLen)
			}
		}
		maxAvail := PageSize - int(p.FreeSpaceStart()) - otherLiveBytes
		if maxAvail < len(tuple) {
			return ErrPageFull
		}
		p.setSlot(slot, DeletedSlotOffset, 0)
		p.Compact()
	}
	newEnd := int(p.FreeSpaceEnd()) - len(tuple)
	copy(p.Data[newEnd:newEnd+len(tuple)], tuple)
	p.setFreeSpaceEnd(uint16(newEnd))
	p.setSlot(slot, uint16(newEnd), uint16(len(tuple)))
	p.Dirty = true
	return nil
}

// DeleteTuple tombstones the slot while keeping all other SlotIDs stable.
func (p *Page) DeleteTuple(slot SlotID) error {
	if uint16(slot) >= p.SlotCount() {
		return ErrSlotNotFound
	}
	off, _ := p.getSlot(slot)
	if off == DeletedSlotOffset {
		return ErrSlotNotFound
	}
	p.setSlot(slot, DeletedSlotOffset, 0)
	p.Dirty = true
	return nil
}

// Compact defragments tuple payloads toward the end of the page while preserving all SlotIDs.
func (p *Page) Compact() {
	slotCount := p.SlotCount()
	var tmp [PageSize]byte
	writeEnd := PageSize
	for i := uint16(0); i < slotCount; i++ {
		off, length := p.getSlot(SlotID(i))
		if off == DeletedSlotOffset || length == 0 {
			continue
		}
		writeEnd -= int(length)
		copy(tmp[writeEnd:writeEnd+int(length)], p.Data[off:off+length])
		p.setSlot(SlotID(i), uint16(writeEnd), length)
	}
	freeStart := int(p.FreeSpaceStart())
	for i := freeStart; i < writeEnd; i++ {
		p.Data[i] = 0
	}
	copy(p.Data[writeEnd:PageSize], tmp[writeEnd:PageSize])
	p.setFreeSpaceEnd(uint16(writeEnd))
	p.Dirty = true
}
