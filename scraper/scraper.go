package scraper

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/xucaleb6335/simple-web-crawler/datastructures"
	"golang.org/x/net/html"
)

func Crawl(initialUrl string, maxCrawlPages uint16, maxTokenPerPage uint16, keywords []string) {
	q := datastructures.Queue{Elements: make([]string, 0)}
	seen := datastructures.Set{Elements: make(map[string]bool)}
	ch := make(chan []byte)

	parseComplete := make(chan bool)

	var mux sync.Mutex

	urlLinkFreq := make(map[string]int)

	//Breadth First Search loop
	q.Enqueue(initialUrl)
	for q.Size() > 0 && seen.Size() < int(maxCrawlPages) {
		currUrl, _ := q.Dequeue()

		if !seen.AddIfAbsent(currUrl) {
			continue
		}

		//goroutine to scrape first page
		go ScrapeOnePage(currUrl, ch, &q)

		nextHTML := <-ch
		if nextHTML == nil {
			continue // fetch failed, skip this page
		}

		//Once a page is scraped, parse it while a new one is being scraped
		go func(url string, content []byte) {
			mux.Lock()
			ParseHTML(url, content, maxTokenPerPage, &q, &urlLinkFreq, keywords)
			mux.Unlock()
			parseComplete <- true
		}(currUrl, nextHTML)

		<-parseComplete
	}
	defer fmt.Println("Pages Scraped: ", seen.Size())
	defer fmt.Println(urlLinkFreq)
	fmt.Println("Finished Crawling")
}

func ScrapeOnePage(url string, c chan []byte, q *datastructures.Queue) {
	response, err := http.Get(url)

	if err != nil {
		fmt.Println("Error fetching url:", err)
		c <- nil // still send, so Crawl isn't left waiting on the channel
		return
	}

	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)

	c <- body
}
func ParseHTML(url string, content []byte, maxTokens uint16, q *datastructures.Queue, m *map[string]int, keywords []string) {
	//Analyzes the HTML and enqueues for BFS

	z := html.NewTokenizer(bytes.NewReader(content))
	var tokens uint16 = 0
	var numLinks = 0

	for tokens < maxTokens {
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
				numLinks++
				q.Enqueue(url)
			}
		}
		tokens++
	}

	(*m)[url] = numLinks
}
func getLink(token html.Token) (valid bool, url string) {
	for _, t := range token.Attr {
		if t.Key == "href" {
			if len(t.Val) == 0 || !strings.HasPrefix(t.Val, "http") {
				valid = false
				url = t.Val
				return valid, url
			}
			valid = true
			url = t.Val
		}
	}
	return valid, url
}

// returns (true, int) if url contains keywords from keywords array, and returns also the number of keywords
// returns (false, 0) if no url contains keywords from keywords array
// We score the URLs based on num keywords.
func hasKeywords(url string, keywords []string) (bool, int) {
	hasKeywordsFlag := false
	numKeywords := 0
	for _, word := range keywords {
		if strings.Contains(url, word) {
			hasKeywordsFlag = true
			numKeywords++
		}
	}
	return hasKeywordsFlag, numKeywords
}
