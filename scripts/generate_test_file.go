package main

import (
	"fmt"
	"log"
	"math/rand/v2"
	"os"
)

var letters = []byte{'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l'}

func generateRandomString() string {
	length := rand.IntN(120)
	b := make([]byte, 0, length)
	for i := 0; i < length; i++ {
		b = append(b, letters[rand.IntN(len(letters))])
	}
	return string(b)
}

func main() {
	file, err := os.Create("text.txt")
	if err != nil {
		log.Fatal(err)
	}

	for i := 0; i < 1000; i++ {
		fmt.Fprintln(file, generateRandomString())
	}

	defer file.Close()

}
