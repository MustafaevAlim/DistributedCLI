package coordinator

import (
	"distributed-cli/pkg/worker"
	"errors"
	"strconv"
	"strings"
)

type HeapItem struct {
	value    string
	readerID int
}

type MinHeap struct {
	items []*HeapItem
	flags *worker.FlagsForSort
}

func (h MinHeap) Len() int {
	return len(h.items)
}

func (h MinHeap) Less(i, j int) bool {
	a := h.items[i].value
	b := h.items[j].value

	if h.flags != nil && h.flags.FlagB {
		a = strings.TrimSpace(a)
		b = strings.TrimSpace(b)
	}

	var cmp bool

	if h.flags != nil && h.flags.FlagN {
		va, errA := strconv.ParseFloat(a, 64)
		vb, errB := strconv.ParseFloat(b, 64)
		if errA == nil && errB == nil {
			cmp = va < vb
		} else {
			cmp = a < b
		}
	} else if h.flags != nil && h.flags.FlagH {
		va, errA := parseHumanSize(a)
		vb, errB := parseHumanSize(b)
		if errA == nil && errB == nil {
			cmp = va < vb
		} else {
			cmp = a < b
		}
	} else if h.flags != nil && h.flags.FlagM {
		monthA, ok1 := months[a]
		monthB, ok2 := months[b]
		if ok1 && ok2 {
			cmp = monthA < monthB
		} else {
			cmp = a < b
		}
	} else {
		cmp = a < b
	}

	if h.flags != nil && h.flags.FlagR {
		return !cmp
	}
	return cmp
}

func (h MinHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func (h *MinHeap) Push(x interface{}) {
	item := x.(*HeapItem)
	h.items = append(h.items, item)
}

func (h *MinHeap) Pop() interface{} {
	old := h.items
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	h.items = old[0 : n-1]
	return item
}

var months = map[string]int{
	"Jan": 0, "Feb": 1, "Mar": 2, "Apr": 3,
	"May": 4, "Jun": 5, "Jul": 6, "Aug": 7,
	"Sep": 8, "Oct": 9, "Nov": 10, "Dec": 11,
}

func parseHumanSize(s string) (float64, error) {
	multipliers := map[byte]float64{
		'K': 1024,
		'M': 1024 * 1024,
		'G': 1024 * 1024 * 1024,
	}

	n := len(s)
	if n == 0 {
		return 0, errors.New("пустая строка")
	}

	multPart, ok := multipliers[s[n-1]]
	var numPart string
	if ok {
		numPart = s[:n-1]
	} else {
		numPart = s
		multPart = 1
	}

	val, err := strconv.ParseFloat(numPart, 64)
	if err != nil {
		return 0, err
	}
	return val * multPart, nil
}
