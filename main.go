package main

import (
	"bufio"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/xucaleb6335/simple-web-crawler/scraper"
)

const (
	maxCrawlPages    = 50
	maxTokensPerPage = 2500
	numWorkers       = 16
)

func main() {
	fmt.Println("init main")
	defer fmt.Println("Finished Main")

	r := bufio.NewReader(os.Stdin)
	fmt.Print("Enter starting url: ")
	initUrl, err := r.ReadString('\n')

	if err != nil && err != io.EOF {
		fmt.Println("error reading input:", err)
		return
	}

	initUrl = strings.TrimSpace(strings.TrimPrefix(initUrl, string(rune(0xFEFF))))
	if initUrl == "" {
		fmt.Println("no url entered")
		return
	}

	if !strings.HasPrefix(initUrl, "http://") && !strings.HasPrefix(initUrl, "https://") {
		initUrl = "https://" + initUrl
	}
	if u, err := url.ParseRequestURI(initUrl); err != nil || u.Host == "" {
		fmt.Println("invalid url:", initUrl)
		return
	}

	fmt.Println(initUrl)

	//Tests and stuff
	keywords := []string{"computer", "science", "engineering"}

	start := time.Now()
	scraper.Crawl(initUrl, maxCrawlPages, maxTokensPerPage, keywords)
	fmt.Println("Sequential crawl took:", time.Since(start))

	start = time.Now()
	scraper.ParallelCrawl(initUrl, numWorkers, maxCrawlPages, maxTokensPerPage, &keywords)
	fmt.Println("Parallel crawl took:", time.Since(start))
	//End of Tests and stuff
}
