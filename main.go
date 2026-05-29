package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"sync"
)


type Job struct {
	fileName string
}


type Result struct {
	fileName   string
	errorCount int
	lines      []string
}

func main() {

	filesToScan := []string{"server.log", "auth.log", "database.log"}

	
	jobChan := make(chan Job, len(filesToScan))
	resultChan := make(chan Result, len(filesToScan))

	
	var wg sync.WaitGroup

	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go worker(jobChan, resultChan, &wg)
	}

	for _, file := range filesToScan {
		jobChan <- Job{fileName: file}
	}
	close(jobChan) 

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	fmt.Println("--- Log Aggregation Results ---")
	totalErrors := 0
	for result := range resultChan {
		fmt.Printf("\n📄 File: %s (Found %d ERRORS)\n", result.fileName, result.errorCount)
		totalErrors += result.errorCount

		
		for _, line := range result.lines {
			fmt.Printf("   -> %s\n", line)
		}
	}

	fmt.Printf("\n=== Scan Complete. Total Enterprise Errors: %d ===\n", totalErrors)
}


func worker(jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done() 

	
	for job := range jobs {
		file, err := os.Open(job.fileName)
		if err != nil {
			
			results <- Result{fileName: job.fileName, errorCount: 0}
			continue
		}

		var foundLines []string
		errorCount := 0


		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "ERROR") {
				errorCount++
				foundLines = append(foundLines, line)
			}
		}
		file.Close()

		results <- Result{
			fileName:   job.fileName,
			errorCount: errorCount,
			lines:      foundLines,
		}
	}
}
