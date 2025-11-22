package coordinator

import (
	"bufio"
	"container/heap"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"distributed-cli/pkg/proto/pb"
	"distributed-cli/pkg/worker"
)

const chunkSize = 1000

type Coordinator struct {
	workers     []string
	mu          sync.Mutex
	results     map[int]*workerProcessingInfo
	connections map[string]*grpc.ClientConn
	quorum      int
}

type workerProcessingInfo struct {
	countProcessingChunk int
	countTotalChunk      int
}

type workerResult struct {
	workerID int
	data     []string
	err      error
}

func NewCoordinator(workers []string) *Coordinator {
	results := make(map[int]*workerProcessingInfo)

	for i := range len(workers) {
		results[i] = &workerProcessingInfo{}
	}

	return &Coordinator{
		workers:     workers,
		connections: make(map[string]*grpc.ClientConn),
		quorum:      len(workers)/2 + 1,
		results:     results,
	}
}

// основная функция сортировки, в которой данные отсылаются воркерам и собирается результат
func (c *Coordinator) DistributeSort(ctx context.Context, in io.ReadCloser, out io.Writer, flags []string) error {
	flagStruct, err := worker.NewFlagsForSort(flags)
	if err != nil {
		return err
	}
	defer in.Close()

	numWorkers := len(c.workers)

	chunk := make([]string, 0, chunkSize)
	chunkID := 0

	resultsCh := make(chan workerResult, len(c.workers))
	var wg sync.WaitGroup

	files := make(chan string, len(c.workers))

	scanner := bufio.NewScanner(in)

	for scanner.Scan() {
		chunk = append(chunk, scanner.Text())

		if len(chunk) >= chunkSize {
			workerID := chunkID % numWorkers
			c.mu.Lock()
			c.results[workerID].countTotalChunk++
			c.mu.Unlock()

			chunkCopy := make([]string, len(chunk))
			copy(chunkCopy, chunk)
			wg.Add(1)
			go func(wID int, cID int, data []string) {
				defer wg.Done()
				sorted, err := c.sendToWorker(ctx, c.workers[wID], data, flagStruct)
				resultsCh <- workerResult{
					workerID: wID,
					data:     sorted,
					err:      err,
				}
			}(workerID, chunkID, chunkCopy)

			chunk = make([]string, 0, chunkSize)
			chunkID++
		}
	}

	if len(chunk) > 0 {
		workerID := chunkID % numWorkers
		c.mu.Lock()
		c.results[workerID].countTotalChunk++
		c.mu.Unlock()
		wg.Add(1)
		go func(wID int, cID int, data []string) {
			defer wg.Done()
			sorted, err := c.sendToWorker(ctx, c.workers[wID], data, flagStruct)
			resultsCh <- workerResult{
				workerID: wID,
				data:     sorted,
				err:      err,
			}
		}(workerID, chunkID, chunk)
		chunkID++
	}

	if scanner.Err() != nil {
		return scanner.Err()
	}

	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	var saveWg sync.WaitGroup

	saveWg.Add(1)
	go func() {
		defer saveWg.Done()
		if err := c.saveSortedChunkInFile(resultsCh, files); err != nil {
			log.Println(err)
			return
		}
	}()

	filesForMerge := make([]string, 0)
	saveWg.Add(1)
	go func() {
		defer saveWg.Done()
		for filename := range files {
			filesForMerge = append(filesForMerge, filename)
		}
	}()

	saveWg.Wait()

	if c.countSuccessful() < c.quorum {
		for _, filename := range filesForMerge {
			if err := os.Remove(filename); err != nil {
				log.Println(err)
			}
		}
		return fmt.Errorf("quorum not reached")
	}
	return c.mergeFiles(filesForMerge, out, flagStruct)
}

// считает, что воркер отработал успешно, если обработал все выделенные ему чанки
func (c *Coordinator) countSuccessful() int {
	count := 0
	for _, info := range c.results {
		if info.countProcessingChunk == info.countTotalChunk {
			count++
		}
	}
	return count
}

// мердж сорт для конечного результата
func (c *Coordinator) mergeFiles(filenames []string, out io.Writer, flags *worker.FlagsForSort) error {
	files := make([]*os.File, len(filenames))
	readers := make([]*bufio.Scanner, len(filenames))

	for i, filename := range filenames {
		f, err := os.Open(filename)
		if err != nil {
			return err
		}
		files[i] = f
		readers[i] = bufio.NewScanner(f)
	}

	defer func() {
		for i, f := range files {
			if f != nil {
				f.Close()
				os.Remove(filenames[i])
			}
		}
	}()

	h := &MinHeap{
		items: make([]*HeapItem, 0, len(filenames)),
		flags: flags,
	}
	heap.Init(h)

	for i, scanner := range readers {
		if scanner.Scan() {
			heap.Push(h, &HeapItem{
				value:    scanner.Text(),
				readerID: i,
			})
		}
	}

	var prevLine string
	for h.Len() > 0 {
		item := heap.Pop(h).(*HeapItem)

		if flags.FlagU {
			if item.value == prevLine {
				if readers[item.readerID].Scan() {
					heap.Push(h, &HeapItem{
						value:    readers[item.readerID].Text(),
						readerID: item.readerID,
					})
				}
				continue
			}
			prevLine = item.value
		}
		_, err := fmt.Fprintln(out, item.value)
		if err != nil {
			return err
		}

		if readers[item.readerID].Scan() {
			heap.Push(h, &HeapItem{
				value:    readers[item.readerID].Text(),
				readerID: item.readerID,
			})
		}
	}

	for _, scanner := range readers {
		if err := scanner.Err(); err != nil {
			return err
		}
	}

	return nil
}

// сохраняет результат работы воркера в файл
func (c *Coordinator) saveSortedChunkInFile(results <-chan workerResult, files chan<- string) error {
	defer close(files)
	for result := range results {
		if result.err == nil {
			file, err := os.CreateTemp("/tmp", "")
			if err != nil {
				log.Println(err)
			}

			_, err = fmt.Fprint(file, strings.Join(result.data, "\n"))
			if err != nil {
				log.Println(err)
			}
			file.Close()
			files <- file.Name()
			c.mu.Lock()
			c.results[result.workerID].countProcessingChunk++
			c.mu.Unlock()

		} else {
			log.Println(result.err)
		}
	}
	return nil
}

func (c *Coordinator) sendToWorker(ctx context.Context, addr string, data []string, flags *worker.FlagsForSort) ([]string, error) {
	conn, err := c.getConnection(addr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	client := pb.NewWorkerClient(conn)
	resp, err := client.SortChunk(ctx, &pb.SortRequest{
		Lines: data,
		FlagN: flags.FlagN,
		FlagR: flags.FlagR,
		FlagU: flags.FlagU,
		FlagM: flags.FlagM,
		FlagB: flags.FlagB,
		FlagH: flags.FlagH,
		FlagK: flags.FlagK,
	})
	if err != nil {
		return nil, err
	}
	return resp.SortedLines, nil
}

func (c *Coordinator) getConnection(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if conn, ok := c.connections[addr]; ok {
		return conn, nil
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(
		insecure.NewCredentials(),
	))
	if err != nil {
		return nil, err
	}

	c.connections[addr] = conn
	return conn, err
}

func (c *Coordinator) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, conn := range c.connections {
		conn.Close()
	}
	return nil
}

func ParseArgs(args []string) ([]string, io.ReadCloser, string, error) {
	flags := make([]string, 0, 2)
	var in io.ReadCloser
	var outputFile string

	for i := 2; i < len(args); i++ {
		v := args[i]
		if v[0] == '-' {
			if v == "-o" && i+1 < len(args) {
				outputFile = args[i+1]
				i++
			} else {
				flags = append(flags, v)
			}
		} else if unicode.IsDigit(rune(v[0])) {
			flags = append(flags, v)
		} else {
			file, err := os.Open(v)
			if err != nil {
				return nil, nil, "", err
			}
			in = file
		}
	}

	if in == nil {
		in = os.Stdin
	}

	return flags, in, outputFile, nil
}
