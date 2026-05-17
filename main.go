package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type Result struct {
	URL        string
	StatusCode int
	Duration   int
	Err        error
}

func worker(urls <-chan string, results chan<- Result, wg *sync.WaitGroup, timeout int, limiter *rate.Limiter) {
	defer wg.Done()

	for url := range urls {
		limiter.Wait(context.Background())

		client := &http.Client{
			Timeout: time.Duration(timeout) * time.Second,
		}

		start := time.Now()
		resp, err := client.Get(url)
		if err != nil {
			results <- Result{
				URL: url,
				Err: err,
			}
			continue
		}

		duration := int(time.Since(start).Milliseconds())
		results <- Result{
			URL:        url,
			StatusCode: resp.StatusCode,
			Duration:   duration,
			Err:        nil,
		}
		resp.Body.Close()
	}
}

func producer(filePath string, urls chan<- string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		urls <- scanner.Text()
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	return nil
}

func collector(results <-chan Result, wg *sync.WaitGroup) {
	defer wg.Done()

	total := 0
	success := 0
	failed := 0
	errors := 0
	totalTime := 0
	resultSlice := make([]Result, 0)

	for result := range results {
		total += 1

		if result.Err != nil {
			fmt.Printf("---  ---  %s (%s)\n", result.URL, result.Err.Error())
			errors += 1
		} else {
			resultSlice = append(resultSlice, result)
			fmt.Printf("%d  %dms  %s\n", result.StatusCode, result.Duration, result.URL)
			if 200 <= result.StatusCode && result.StatusCode < 300 {
				success += 1
			} else {
				failed += 1
			}
			totalTime += result.Duration
		}
	}

	sort.Slice(resultSlice, func(i, j int) bool {
		return resultSlice[i].Duration > resultSlice[j].Duration
	})

	fmt.Println("\n===== Summary =====")
	fmt.Printf("Total:   %d\n", total)
	fmt.Printf("Success: %d (%.1f%%)\n", success, float64(success)/float64(total)*100)
	fmt.Printf("Failed:  %d\n", failed)
	fmt.Printf("Errors:  %d\n", errors)
	fmt.Printf("AvgTime: %dms\n", totalTime/(success+failed))
	fmt.Println("Slowest:")
	for i, r := range resultSlice {
		fmt.Printf("  %d. %s (%dms)\n", i, r.URL, r.Duration)
	}
}

func main() {
	filePath := flag.String("file", "urls.txt", "Target URL file path")
	workerCount := flag.Int("workers", 3, "Number of concurrent workers")
	timeout := flag.Int("timeout", 5, "Timeout in seconds")
	rps := flag.Int("rps", 10, "Requests per second limit")

	flag.Parse()

	urls := make(chan string)
	results := make(chan Result)

	limiter := rate.NewLimiter(rate.Limit(*rps), *rps)

	var workerWg sync.WaitGroup
	for range *workerCount {
		workerWg.Add(1)
		go worker(urls, results, &workerWg, *timeout, limiter)
	}

	var collectorWg sync.WaitGroup
	collectorWg.Add(1)
	go collector(results, &collectorWg)

	go func() {
		if err := producer(*filePath, urls); err != nil {
			log.Fatalf("error while reading files: %v", err)
		}
		close(urls)
	}()

	go func() {
		workerWg.Wait()
		close(results)
	}()

	collectorWg.Wait()
}
