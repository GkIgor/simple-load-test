package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type Result struct {
	URL        string
	StatusCode int
	Duration   time.Duration
	Error      string
	Tenant     string
}

type LoginResponse struct {
	Data struct {
		AccessToken string `json:"accessToken"`
	} `json:"data"`
}

func main() {
	baseURL := "https://api.meusite.com"
	endpoints := []string{"/health", "/status", "/data"}

	// tenants com credenciais de login
	tenants := []map[string]string{
		{"email": "tenant1@teste.com", "password": "123456"},
		{"email": "tenant2@teste.com", "password": "123456"},
	}

	totalRequests := 1000
	concurrency := 50
	delay := 50 * time.Millisecond

	runLoadTest(baseURL, endpoints, tenants, totalRequests, concurrency, delay)
}

func runLoadTest(baseURL string, endpoints []string, tenants []map[string]string, totalRequests, concurrency int, delay time.Duration) {
	client := &http.Client{Timeout: 10 * time.Second}
	semaphore := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex

	results := make([]Result, 0, totalRequests*len(endpoints)*len(tenants))
	start := time.Now()

	for _, tenant := range tenants {
		token, err := loginTenant(baseURL, tenant["email"], tenant["password"])
		if err != nil {
			fmt.Printf("Erro ao logar tenant %s: %v\n", tenant["email"], err)
			continue
		}

		fmt.Printf("Login tenant %s OK.\n", tenant["email"])

		for i := 0; i < totalRequests; i++ {
			for _, endpoint := range endpoints {
				wg.Add(1)
				semaphore <- struct{}{}

				go func(endpoint string, token string, tenantEmail string) {
					defer wg.Done()
					url := baseURL + endpoint
					begin := time.Now()

					req, _ := http.NewRequest("GET", url, nil)
					req.Header.Set("Authorization", "Bearer "+token)

					resp, err := client.Do(req)
					duration := time.Since(begin)

					r := Result{URL: url, Duration: duration, Tenant: tenantEmail}
					if err != nil {
						r.Error = err.Error()
						fmt.Printf("[%s] Erro em %s: %v\n", tenantEmail, url, err)
					} else {
						r.StatusCode = resp.StatusCode
						fmt.Printf("[%s] [%d] %s (%v)\n", tenantEmail, resp.StatusCode, url, duration)
						resp.Body.Close()
					}

					mu.Lock()
					results = append(results, r)
					mu.Unlock()
					<-semaphore
				}(endpoint, token, tenant["email"])

				time.Sleep(delay)
			}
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

	writer.Write([]string{"Tenant", "URL", "StatusCode", "Duration(ms)", "Error"})
	for _, r := range results {
		writer.Write([]string{
			r.Tenant,
			r.URL,
			fmt.Sprintf("%d", r.StatusCode),
			fmt.Sprintf("%.2f", float64(r.Duration.Milliseconds())),
			r.Error,
		})
	}

	fmt.Printf("Logs salvos em %s\n", filename)
}

func loginTenant(baseURL, email, password string) (string, error) {
	body := fmt.Sprintf(`{"email":"%s","password":"%s"}`, email, password)
	resp, err := http.Post(baseURL+"/auth/login", "application/json", strings.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		data, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("login falhou (%d): %s", resp.StatusCode, string(data))
	}

	var result LoginResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}

	return result.Data.AccessToken, nil
}
