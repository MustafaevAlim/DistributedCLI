package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os/exec"
	"testing"

	"distributed-cli/pkg/coordinator"
)

func generateTestData(lines int) []byte {
	var buf bytes.Buffer
	for i := 0; i < lines; i++ {
		buf.WriteString(fmt.Sprintf("line %d\n", rand.Intn(10000)))
	}
	return buf.Bytes()
}

func BenchmarkDistributedSort_5Workers(b *testing.B) {
	data := generateTestData(10_000_000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		in := io.NopCloser(bytes.NewReader(data))
		out := &bytes.Buffer{}

		coord := coordinator.NewCoordinator([]string{
			"localhost:5001",
			"localhost:5002",
			"localhost:5003",
			"localhost:5004",
			"localhost:5005",
		})

		err := coord.DistributeSort(context.Background(), in, out, []string{})
		if err != nil {
			b.Fatal(err)
		}
		coord.Close()
	}
}

func BenchmarkDistributedSort_3Workers(b *testing.B) {
	data := generateTestData(10_000_000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		in := io.NopCloser(bytes.NewReader(data))
		out := &bytes.Buffer{}

		coord := coordinator.NewCoordinator([]string{
			"localhost:5001",
			"localhost:5002",
			"localhost:5003",
		})

		err := coord.DistributeSort(context.Background(), in, out, []string{})
		if err != nil {
			b.Fatal(err)
		}
		coord.Close()
	}
}

func BenchmarkSystemSort(b *testing.B) {
	data := generateTestData(10_000_000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cmd := exec.Command("sort")
		cmd.Stdin = bytes.NewReader(data)
		out := &bytes.Buffer{}
		cmd.Stdout = out

		err := cmd.Run()
		if err != nil {
			b.Fatal(err)
		}
	}
}
