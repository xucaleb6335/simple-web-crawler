package scraper

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/xucaleb6335/simple-web-crawler/datastructures"
	"golang.org/x/net/html"
)

func ParallelCrawl(initialUrl string, numWorkers uint8, maxCrawlPages uint16, maxTokensPerPage uint16, keywords *[]string) {
	fmt.Println("Start ParallelCrawl")
	defer fmt.Println("Finished ParallelCrawl")

	jobs := make(chan string, 100)
	pq := datastructures.NewPriorityQueue(false) // max-heap
	seen := datastructures.Set{Elements: make(map[string]bool)}
	var wg sync.WaitGroup
	var queueMux sync.Mutex

	searchedUrls := datastructures.Queue{Elements: make([]string, 0)}

	inFlight := 0 // number of urls currently being processed, protected by qMux, like a semaphore
	initialUrl = strings.TrimSpace(initialUrl)
	if initialUrl == "" {
		fmt.Println("Empty URL provided.")
		return
	}
	if maxCrawlPages == 0 {
		fmt.Println("maxCrawlPages is 0. Nothing to crawl.")
		return
	}

	seen.Add(initialUrl)
	searchedUrls.Enqueue(initialUrl)
	pq.Push(initialUrl, 0 /* score calculator */)

	//Create Workers

	for i := uint8(0); i < numWorkers; i++ {
		id := i
		wg.Add(1)

		go func() {
			fmt.Printf("worker {%d}\n", id)
			defer wg.Done()
			worker(maxTokensPerPage, maxCrawlPages, jobs, pq, &queueMux, &seen, &inFlight, &searchedUrls, keywords)
		}()
	}

	//Goroutine to feed the jobs channel from the queue
	wg.Add(1)
	go func() {
		//basically
		defer wg.Done()

		for {
			queueMux.Lock()

			if pq.Size() > 0 && len(jobs) < cap(jobs) {
				scoreValueObj, err := pq.Pop()

				if err != nil {
					fmt.Println("Error popping from priority queue")
					queueMux.Unlock()
					close(jobs)
					return
				}

				inFlight++ //incr number of dispatched jobs not finished processing
				queueMux.Unlock()
				jobs <- scoreValueObj.Value //Feed the job/queue channel
			} else {
				shouldClose := pq.Size() == 0 && inFlight == 0
				queueMux.Unlock()

				if shouldClose {
					close(jobs)
					break
				}

				time.Sleep(100 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
	queueMux.Lock()

	for i, url := range searchedUrls.Elements {
		fmt.Printf("\n%d: %s\n", i+1, url)
	}

}

func worker(maxTokensPerPage uint16, maxCrawlPages uint16, jobs chan string, pq *datastructures.PriorityQueue, qMux *sync.Mutex, seen *datastructures.Set, inFlight *int, searchedUrls *datastructures.Queue, keywords *[]string) {
	for url := range jobs {
		fmt.Printf("Received Job: %s\n", url)

		scrapePageInParallel(url, maxTokensPerPage, maxCrawlPages, pq, qMux, seen, searchedUrls, keywords)
		//Probably replace this with atomic instructinos later
		qMux.Lock()
		*inFlight--
		qMux.Unlock()
	}
}
func scrapePageInParallel(url string, maxTokensPerPage uint16, maxCrawlPages uint16, pq *datastructures.PriorityQueue, qMux *sync.Mutex, seen *datastructures.Set, searchedUrls *datastructures.Queue, keywords *[]string) {

	res, err := http.Get(url)

	if err != nil {
		fmt.Println("Error fetching data:", err)
		return
	}

	defer res.Body.Close()

	body, err := io.ReadAll(res.Body)

	if err != nil {
		return
	}

	parseHTMLInsideWorker(body, maxTokensPerPage, maxCrawlPages, pq, qMux, seen, searchedUrls, keywords)

}
func parseHTMLInsideWorker(content []byte, maxTokensPerPage uint16, maxCrawlPages uint16, pq *datastructures.PriorityQueue, qMux *sync.Mutex, seen *datastructures.Set, searchedUrls *datastructures.Queue, keywords *[]string) {
	z := html.NewTokenizer(bytes.NewReader(content))
	var tokens uint16 = 0

	for tokens < maxTokensPerPage {
		tt := z.Next() //

		if tt == html.ErrorToken {
			// ErrorToken also means "reached the end of the page" (io.EOF),
			if z.Err() != io.EOF {
				fmt.Println("Error processing token:", z.Err())
			}
			break
		}

		token := z.Token()

		//Only enqueue links (anchor tags)
		if token.Type == html.StartTagToken {
			valid, url := getLink(token)

			if valid {
				searchedUrls.Enqueue(url)
				seen.Add(url)
				pq.Push(url, 0 /* something to calc keywordscore */)
			}
		}
		tokens++
	}
}
