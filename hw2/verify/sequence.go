package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

func findGaps(sequences []int64) (string, uint64) {
	slices.Sort(sequences)
	var gaps []string
	var previous int64
	var missing uint64
	for _, seq := range sequences {
		if seq <= previous {
			continue
		}
		if seq-previous == 2 {
			gaps = append(gaps, strconv.FormatInt(previous+1, 10))
		} else if seq-previous > 2 {
			gaps = append(gaps, fmt.Sprintf("%d-%d", previous+1, seq-1))
		}
		missing += uint64(seq - previous - 1)
		previous = seq
	}
	if len(gaps) == 0 {
		return "none", 0
	}
	return strings.Join(gaps, ","), missing
}

func countInversions(sequences, scratch []int64) uint64 {
	if len(sequences) < 2 {
		return 0
	}
	middle := len(sequences) / 2
	left, right := sequences[:middle], sequences[middle:]
	count := countInversions(left, scratch[:middle]) + countInversions(right, scratch[middle:])
	remaining := scratch
	for len(left) > 0 && len(right) > 0 {
		if left[0] <= right[0] {
			remaining[0], left = left[0], left[1:]
		} else {
			remaining[0], right = right[0], right[1:]
			count += uint64(len(left))
		}
		remaining = remaining[1:]
	}
	remaining = remaining[copy(remaining, left):]
	copy(remaining, right)
	copy(sequences, scratch)
	return count
}
