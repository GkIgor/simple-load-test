package main

import (
	"encoding/csv"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

type Result struct {
	URL        string
	StatusCode int
	Duration   time.Duration
	Error      string
}

func main() {
	// Configuração
	baseURL := "https://api.meusite.com"
	endpoints := []string{"/health", "/status", "/data"}
	totalRequests := 1000
	concurrency := 50
	delay := 50 * time.Millisecond

	runLoadTest(baseURL, endpoints, totalRequests, concurrency, delay)
}

func runLoadTest(baseURL string, endpoints []string, totalRequests, concurrency int, delay time.Duration) {
	client := &http.Client{Timeout: 10 * time.Second}
	semaphore := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex

	results := make([]Result, 0, totalRequests*len(endpoints))
	start := time.Now()

	for i := 0; i < totalRequests; i++ {
		for _, endpoint := range endpoints {
			wg.Add(1)
			semaphore <- struct{}{}

			go func(endpoint string) {
				defer wg.Done()
				url := baseURL + endpoint
				begin := time.Now()
				resp, err := client.Get(url)
				duration := time.Since(begin)

				r := Result{URL: url, Duration: duration}
				if err != nil {
					r.Error = err.Error()
					fmt.Printf("Erro em %s: %v\n", url, err)
				} else {
					r.StatusCode = resp.StatusCode
					fmt.Printf("[%d] %s (%v)\n", resp.StatusCode, url, duration)
					resp.Body.Close()
				}

				mu.Lock()
				results = append(results, r)
				mu.Unlock()
				<-semaphore
			}(endpoint)

			time.Sleep(delay)
		}
	}

	wg.Wait()
	totalTime := time.Since(start)

	var success, failed int
	var totalDuration time.Duration
	for _, r := range results {
		if r.Error == "" && r.StatusCode < 500 {
			success++
		} else {
			failed++
		}
		totalDuration += r.Duration
	}
	avgTime := totalDuration / time.Duration(len(results))

	fmt.Printf("\nTotal: %d | Sucesso: %d | Erros: %d | Tempo médio: %v | Duração total: %v\n",
		len(results), success, failed, avgTime, totalTime)

	timestamp := time.Now().Format("2006-01-02_15-04-05")
	filename := fmt.Sprintf("log_%s.csv", timestamp)

	file, err := os.Create(filename)
	if err != nil {
		fmt.Println("Erro ao criar CSV:", err)
		return
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	writer.Write([]string{"URL", "StatusCode", "Duration(ms)", "Error"})
	for _, r := range results {
		writer.Write([]string{
			r.URL,
			fmt.Sprintf("%d", r.StatusCode),
			fmt.Sprintf("%.2f", float64(r.Duration.Milliseconds())),
			r.Error,
		})
	}

	fmt.Printf("Logs salvos em %s\n", filename)
}
