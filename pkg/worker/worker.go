package worker

import (
	"context"
	"distributed-cli/pkg/proto/pb"
	"errors"
	"sort"
	"strconv"
	"strings"
)

var months = map[string]int{
	"Jan": 0,
	"Feb": 1,
	"Mar": 2,
	"Apr": 3,
	"May": 4,
	"Jun": 5,
	"Jul": 6,
	"Aug": 7,
	"Sep": 8,
	"Oct": 9,
	"Nov": 10,
	"Dec": 11,
}

type FlagsForSort struct {
	FlagN bool
	FlagR bool
	FlagU bool
	FlagM bool
	FlagB bool
	FlagH bool
	FlagK int32
}

func NewFlagsForSort(flags []string) (*FlagsForSort, error) {
	flagStruct := &FlagsForSort{}
	if len(flags) != 0 {
		for i := 1; i < len(flags[0]); i++ {

			switch flags[0][i] {
			case 'n':
				flagStruct.FlagN = true
			case 'r':
				flagStruct.FlagR = true
			case 'u':
				flagStruct.FlagU = true
			case 'M':
				flagStruct.FlagM = true
			case 'b':
				flagStruct.FlagB = true

			case 'h':
				flagStruct.FlagH = true
			case 'k':
				if len(flags) < 2 {
					return nil, errors.New("ошибка: неверный аругмент -k")
				}
				column, err := strconv.Atoi(flags[1])
				if err != nil {
					return nil, err
				}
				flagStruct.FlagK = int32(column)
			}
		}
	}
	return flagStruct, nil

}

type Worker struct {
	pb.UnimplementedWorkerServer
	id string
}

func NewWorker(id string) *Worker {
	return &Worker{id: id}
}

func getCol(row string, col int) string {
	cols := strings.Split(row, "\t")
	if col-1 < len(cols) {
		return cols[col-1]
	}
	return ""
}

func parseHumanSize(s string) (float64, error) {
	multipliers := map[byte]float64{
		'K': 1024,
		'M': 1024 * 1024,
		'G': 1024 * 1024 * 1024,
	}

	n := len(s)
	if n == 0 {
		return 0, errors.New("пустая строка в определении размера")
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

func compareRows(i, j int, rows []string, flags *FlagsForSort) bool {
	var a string
	var b string
	if flags.FlagK != 0 {
		a = getCol(rows[i], int(flags.FlagK))
		b = getCol(rows[j], int(flags.FlagK))
	} else {
		a = rows[i]
		b = rows[j]
	}

	if flags.FlagB {
		a = strings.TrimSpace(a)
		b = strings.TrimSpace(b)
	}

	var cmp bool
	if flags.FlagN {
		va, errA := strconv.ParseFloat(a, 64)
		vb, errB := strconv.ParseFloat(b, 64)
		if errA == nil && errB == nil {
			cmp = va < vb
		} else {
			cmp = a < b
		}
	} else if flags.FlagH {
		va, errA := parseHumanSize(a)
		vb, errB := parseHumanSize(b)

		if errA == nil && errB == nil {
			cmp = va < vb
		} else {
			cmp = a < b
		}

	} else if flags.FlagM {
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
	if flags.FlagR {
		return !cmp
	}
	return cmp

}

func SortWithFlags(rows []string, flags *FlagsForSort) []string {
	sort.Slice(rows, func(i, j int) bool {
		return compareRows(i, j, rows, flags)
	})

	if flags.FlagU {
		if len(rows) == 0 {
			return rows
		}

		j := 0
		for i := 1; i < len(rows); i++ {
			if rows[i] != rows[j] {
				j++
				rows[j] = rows[i]
			}
		}
		return rows[:j+1]
	}
	return rows
}

func (w *Worker) SortChunk(ctx context.Context, req *pb.SortRequest) (*pb.SortResponse, error) {
	sorted := SortWithFlags(req.Lines, &FlagsForSort{
		FlagN: req.FlagN,
		FlagR: req.FlagR,
		FlagU: req.FlagU,
		FlagM: req.FlagM,
		FlagB: req.FlagB,
		FlagH: req.FlagH,
		FlagK: req.FlagK,
	})
	return &pb.SortResponse{SortedLines: sorted}, nil
}
