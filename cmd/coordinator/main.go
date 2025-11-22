package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"distributed-cli/pkg/coordinator"
)

func main() {
	flags, in, outputFile, err := coordinator.ParseArgs(os.Args)
	if err != nil {
		log.Fatal(err)
	}

	if len(os.Args) < 2 {
		log.Fatalln("not found addres for workers. Usage: coordinator [addr workers] [flags] [file]")
	}
	workers := os.Args[1]

	workerAddrs := strings.Split(workers, ",")
	coord := coordinator.NewCoordinator(workerAddrs)
	defer coord.Close()
	var out io.Writer
	if outputFile != "" {
		file, err := os.Create(outputFile)
		if err != nil {
			log.Fatal(err)
		}
		defer file.Close()
		out = file
	} else {
		out = os.Stdout
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	start := time.Now()
	err = coord.DistributeSort(ctx, in, out, flags)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("time sort file: %s\n", time.Since(start))

}
