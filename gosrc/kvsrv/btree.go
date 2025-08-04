package kvsrv

import (
	"sync"

	"6.5840/kvsrv/rpc"
)

// A versioned value.
type VersionedValue struct {
	V   string
	Ver rpc.Tversion
}

// A B-tree node, which can be either a leaf or an internal node.
type btNode struct {
	leaf     bool
	keys     []string
	values   []*VersionedValue
	children []*btNode
}

// A B-tree implementation.
type BTree struct {
	root     *btNode
	degree   int
	min, max int
	mu       sync.Mutex
}

// DTO representation of a B-tree node.
type BtNodeDTO struct {
	Leaf     bool
	Keys     []string
	Values   []*VersionedValue
	Children []*BtNodeDTO
}

// DTO representation of a B-tree.
type BTreeDTO struct {
	Root   *BtNodeDTO
	Degree int
}

func newNode(degree int, leaf bool) *btNode {
	n := &btNode{leaf: leaf}
	n.keys = make([]string, 0, 2*degree-1)
	n.values = make([]*VersionedValue, 0, 2*degree-1)
	if !leaf {
		n.children = make([]*btNode, 0, 2*degree)
	}
	return n
}

func NewBTree(degree int) *BTree {
	if degree < 2 {
		panic("degree must be at least 2")
	}
	min := degree
	max := 2*degree - 1
	return &BTree{
		root:   newNode(degree, true),
		degree: degree,
		min:    min,
		max:    max,
	}
}

// Get retrieves a value by key.
func (t *BTree) Get(key string) (*VersionedValue, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return get(t.root, key)
}

// Binary search a tree node.
func get(n *btNode, key string) (*VersionedValue, bool) {
	i := 0
	for i < len(n.keys) && key > n.keys[i] {
		i++
	}
	if i < len(n.keys) && key == n.keys[i] {
		return n.values[i], true
	}
	if n.leaf {
		return nil, false
	}
	return get(n.children[i], key)
}

// Set inserts or replaces a key-value pair.
func (t *BTree) Set(key string, val *VersionedValue) (old *VersionedValue, replaced bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.root
	if len(r.keys) == t.max {
		// Root full: split
		s := newNode(t.degree, false)
		s.children = append(s.children, r)
		t.root = s
		s.splitChild(0, t.degree)
		return s.insertNonFull(key, val, t.degree)
	}
	return r.insertNonFull(key, val, t.degree)
}

func (n *btNode) insertNonFull(key string, val *VersionedValue, degree int) (*VersionedValue, bool) {
	i := len(n.keys) - 1
	if n.leaf {
		// Find insertion position
		for i >= 0 && key < n.keys[i] {
			i--
		}
		i++

		// Maybe replace
		if i < len(n.keys) && n.keys[i] == key {
			old := n.values[i]
			n.values[i] = val
			return old, true
		}

		// Insert new key-value pair
		n.keys = append(n.keys, "")
		n.values = append(n.values, nil)
		copy(n.keys[i+1:], n.keys[i:])
		copy(n.values[i+1:], n.values[i:])
		n.keys[i] = key
		n.values[i] = val
		return nil, false
	}

	// Internal node
	for i >= 0 && key < n.keys[i] {
		i--
	}
	i++

	// Child is full: split first
	if len(n.children[i].keys) == 2*degree-1 {
		n.splitChild(i, degree)
		if key > n.keys[i] {
			i++
		}
	}
	return n.children[i].insertNonFull(key, val, degree)
}

func (n *btNode) splitChild(i, degree int) {
	y := n.children[i]

	// Capture the median key-value pair
	medianKey := y.keys[degree-1]
	medianVal := y.values[degree-1]

	// Build the new right node z
	z := newNode(degree, y.leaf)
	z.keys = append(z.keys, y.keys[degree:]...)
	z.values = append(z.values, y.values[degree:]...)
	if !y.leaf {
		z.children = append(z.children, y.children[degree:]...)
	}

	// Shrink y to the left side
	y.keys = y.keys[:degree-1]
	y.values = y.values[:degree-1]
	if !y.leaf {
		y.children = y.children[:degree]
	}

	// Insert z as a new child of n
	n.children = append(n.children, nil)
	copy(n.children[i+2:], n.children[i+1:])
	n.children[i+1] = z

	// Lift the median into n at position i
	n.keys = append(n.keys, "")
	n.values = append(n.values, nil)
	copy(n.keys[i+1:], n.keys[i:])
	copy(n.values[i+1:], n.values[i:])
	n.keys[i] = medianKey
	n.values[i] = medianVal
}

// Range returns all key/value pairs with start <= key <= end in order.
func (t *BTree) Range(start, end string) []struct {
	Key string
	Val *VersionedValue
} {
	t.mu.Lock()
	defer t.mu.Unlock()
	var res []struct {
		Key string
		Val *VersionedValue
	}
	rangeScan(t.root, start, end, &res)
	return res
}

func rangeScan(n *btNode, start, end string, out *[]struct {
	Key string
	Val *VersionedValue
}) {
	i := 0
	// Find first key >= start
	for i < len(n.keys) && n.keys[i] < start {
		i++
	}

	// Iterate through keys until > end
	for i < len(n.keys) && n.keys[i] <= end {
		if !n.leaf {
			rangeScan(n.children[i], start, end, out)
		}
		*out = append(*out, struct {
			Key string
			Val *VersionedValue
		}{Key: n.keys[i], Val: n.values[i]})
		i++
	}
	if !n.leaf {
		rangeScan(n.children[i], start, end, out)
	}
}

// In-order traversal of the B-tree starting from a given key.
func (t *BTree) Ascend(start string, fn func(key string, val *VersionedValue) bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ascend(t.root, start, fn)
}

func ascend(n *btNode, start string, fn func(string, *VersionedValue) bool) bool {
	// Find first index where key >= start
	i := 0
	for i < len(n.keys) && n.keys[i] < start {
		i++
	}

	// Traverse
	for ; i < len(n.keys); i++ {
		if !n.leaf {
			if !ascend(n.children[i], start, fn) {
				return false
			}
			start = "" // only filter on the first child
		}
		if !fn(n.keys[i], n.values[i]) {
			return false
		}
	}
	if !n.leaf {
		return ascend(n.children[len(n.keys)], start, fn)
	}
	return true
}

// Walk the live B-tree and produce a DTO representation that can be encoded.
func (t *BTree) ExportDTO() *BTreeDTO {
	t.mu.Lock()
	defer t.mu.Unlock()

	dto := BTreeDTO{
		Degree: t.degree,
		Root:   t.root.exportDTO(),
	}
	return &dto
}

func (n *btNode) exportDTO() *BtNodeDTO {
	dto := BtNodeDTO{
		Leaf:   n.leaf,
		Keys:   append([]string(nil), n.keys...),
		Values: append([]*VersionedValue(nil), n.values...),
	}
	if !n.leaf {
		dto.Children = make([]*BtNodeDTO, len(n.children))
		for i, child := range n.children {
			dto.Children[i] = child.exportDTO()
		}
	}
	return &dto
}

// Rebuild a live B-tree from a DTO representation.
func (dto *BTreeDTO) ImportDTO() *BTree {
	t := NewBTree(dto.Degree)
	t.root = dto.Root.importDTO(dto.Degree)
	return t
}

func (dto *BtNodeDTO) importDTO(degree int) *btNode {
	n := newNode(degree, dto.Leaf)
	n.keys = append([]string(nil), dto.Keys...)
	n.values = append([]*VersionedValue(nil), dto.Values...)
	if !dto.Leaf {
		n.children = make([]*btNode, len(dto.Children))
		for i, childDTO := range dto.Children {
			n.children[i] = childDTO.importDTO(degree)
		}
	}
	return n
}
