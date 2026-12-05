package main

import (
	"context"       // Provides cancellation and request deadlines.
	"crypto/sha256" // Provides deterministic hashes for filename collision detection.
	"encoding/hex"  // Converts hashes into hexadecimal strings.
	"errors"        // Provides standard error inspection.
	"fmt"           // Provides formatted messages.
	"html"          // Decodes HTML entities.
	"io"            // Provides stream reading and writing.
	"log"           // Provides application logging.
	"net/http"      // Provides HTTP client functionality.
	"net/url"       // Provides URL parsing and manipulation.
	"os"            // Provides filesystem operations.
	"os/signal"     // Provides operating system signal handling.
	"path/filepath" // Provides filesystem path manipulation.
	"regexp"        // Provides regular expression matching.
	"strconv"       // Converts pagination numbers into strings.
	"strings"       // Provides string manipulation.
	"sync"          // Provides goroutine synchronization.
	"sync/atomic"   // Provides atomic counters.
	"syscall"       // Provides operating system signal constants.
	"time"          // Provides timeouts and retry delays.
)

// Application configuration.
const (
	BaseURL                    = "https://www.netum.net/pages/user-manuals"
	SectionID                  = "template--24137269280857__manual_library_japXag"
	DownloadDirectory          = "PDFs"
	FirstPage                  = 1
	LastPage                   = 20
	MaximumConcurrentDownloads = 4
	MaximumRetryAttempts       = 3
	InitialRetryDelay          = 2 * time.Second
	MaximumHTMLSize            = 20 * 1024 * 1024
	HTTPTimeout                = 90 * time.Second
)

// BrowserUserAgent contains the exact user agent supplied by the user.
const BrowserUserAgent = "Mozilla/5.0 (X11; CrOS x86_64 14541.0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"

// Logger provides concurrency-safe application logging.
var Logger = log.New(os.Stdout, "[DEBUG] ", log.Ldate|log.Ltime|log.Lmicroseconds)

// HTTPClient is shared between all workers.
var HTTPClient = &http.Client{
	Timeout: HTTPTimeout,
}

// AnchorTagPattern identifies HTML anchor elements.
var AnchorTagPattern = regexp.MustCompile(`(?is)<a\b[^>]*>`)

// HrefAttributePattern extracts quoted or unquoted href attributes.
var HrefAttributePattern = regexp.MustCompile(`(?is)(^|[[:space:]])href[[:space:]]*=[[:space:]]*("[^"]*"|'[^']*'|[^[:space:]>]+)`)

// InvalidFilenameCharacters matches characters outside the permitted filename alphabet.
var InvalidFilenameCharacters = regexp.MustCompile(`[^a-z0-9_]+`)

// RepeatedUnderscores matches consecutive underscores.
var RepeatedUnderscores = regexp.MustCompile(`_+`)

// PDFJob represents one PDF download task.
type PDFJob struct {
	URL      string
	Filename string
}

// DownloadResult represents the outcome of a download.
type DownloadResult struct {
	URL      string
	Filename string
	Bytes    int64
	Err      error
	Skipped  bool
}

// ApplicationStatistics contains application counters.
type ApplicationStatistics struct {
	Discovered atomic.Int64
	Downloaded atomic.Int64
	Skipped    atomic.Int64
	Failed     atomic.Int64
	Bytes      atomic.Int64
}

// Global application statistics.
var Statistics ApplicationStatistics

// main initializes and runs the scraper.
func main() {
	// Create a context that responds to Ctrl+C and termination signals.
	contextWithCancellation, stopSignalHandling := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	// Ensure signal notification resources are released.
	defer stopSignalHandling()

	// Log application startup.
	Logger.Println("Starting Netum PDF scraper.")

	// Log the configured browser user agent.
	Logger.Printf("User agent: %s", BrowserUserAgent)

	// Log the requested pagination range.
	Logger.Printf("Scraping pages %d through %d.", FirstPage, LastPage)

	// Log the configured download concurrency.
	Logger.Printf("Concurrent download workers: %d", MaximumConcurrentDownloads)

	// Create the download directory.
	if err := os.MkdirAll(DownloadDirectory, 0755); err != nil {
		Logger.Fatalf("Unable to create download directory: %v", err)
	}

	// Collect all matching PDF download jobs.
	pdfJobs := CollectPDFJobs(contextWithCancellation)

	// Log the total number of unique download jobs.
	Logger.Printf("Total unique PDF download jobs: %d", len(pdfJobs))

	// Stop if no PDFs were discovered.
	if len(pdfJobs) == 0 {
		Logger.Println("No matching English PDF files were discovered.")
		PrintStatistics()
		return
	}

	// Start downloading discovered PDFs concurrently.
	ProcessPDFJobs(contextWithCancellation, pdfJobs)

	// Print the final application statistics.
	PrintStatistics()

	// Log application shutdown.
	Logger.Println("Netum PDF scraper finished.")
}

// CollectPDFJobs scrapes all configured pages and discovers unique PDF URLs.
func CollectPDFJobs(contextWithCancellation context.Context) []PDFJob {
	// Initialize the collection of download jobs.
	pdfJobs := make([]PDFJob, 0)

	// Track URLs that have already been discovered.
	discoveredURLs := make(map[string]bool)

	// Track filenames to prevent different URLs from overwriting each other.
	discoveredFilenames := make(map[string]string)

	// Iterate through the configured pagination range.
	for currentPage := FirstPage; currentPage <= LastPage; currentPage++ {
		// Stop scraping when cancellation is requested.
		if contextWithCancellation.Err() != nil {
			Logger.Println("Scraping cancelled.")
			break
		}

		// Log the current page.
		Logger.Printf("========== PAGE %d / %d ==========", currentPage, LastPage)

		// Generate the current pagination URL.
		pageURL := BuildPageURL(currentPage)

		// Retrieve the page HTML.
		htmlDocument, err := FetchHTMLDocument(contextWithCancellation, pageURL)
		if err != nil {
			Logger.Printf("ERROR: Unable to scrape page %d: %v", currentPage, err)
			Statistics.Failed.Add(1)
			continue
		}

		// Extract matching English PDF URLs.
		pdfURLs, err := ExtractEnglishPDFURLs(htmlDocument, pageURL)
		if err != nil {
			Logger.Printf("ERROR: Unable to extract PDFs from page %d: %v", currentPage, err)
			Statistics.Failed.Add(1)
			continue
		}

		// Log the number of discovered PDFs.
		Logger.Printf("Page %d contains %d matching PDFs.", currentPage, len(pdfURLs))

		// Process every discovered PDF URL.
		for _, pdfURL := range pdfURLs {
			// Stop processing when cancellation is requested.
			if contextWithCancellation.Err() != nil {
				break
			}

			// Ignore URLs already discovered on previous pages.
			if discoveredURLs[pdfURL] {
				Logger.Printf("DUPLICATE URL: %s", pdfURL)
				continue
			}

			// Mark the URL as discovered.
			discoveredURLs[pdfURL] = true

			// Increment the discovered PDF counter.
			Statistics.Discovered.Add(1)

			// Generate a sanitized filename.
			pdfFilename, err := GenerateSafeFilename(pdfURL)
			if err != nil {
				Logger.Printf("INVALID FILENAME: %s: %v", pdfURL, err)
				Statistics.Failed.Add(1)
				continue
			}

			// Check whether another URL already owns this filename.
			if existingURL, exists := discoveredFilenames[pdfFilename]; exists {
				if existingURL != pdfURL {
					Logger.Printf("FILENAME COLLISION: %s", pdfFilename)
					Logger.Printf("Existing URL: %s", existingURL)
					Logger.Printf("Conflicting URL: %s", pdfURL)
					Statistics.Failed.Add(1)
					continue
				}
			}

			// Record the filename and its original URL.
			discoveredFilenames[pdfFilename] = pdfURL

			// Construct the destination path.
			destinationPath := filepath.Join(DownloadDirectory, pdfFilename)

			// Skip PDFs that already exist.
			if FileExists(destinationPath) {
				Logger.Printf("ALREADY DOWNLOADED: %s", destinationPath)
				Statistics.Skipped.Add(1)
				continue
			}

			// Create a download job.
			pdfJobs = append(pdfJobs, PDFJob{
				URL:      pdfURL,
				Filename: pdfFilename,
			})

			// Log the newly scheduled download.
			Logger.Printf("QUEUED: %s", pdfFilename)
		}
	}

	// Return all collected download jobs.
	return pdfJobs
}

// BuildPageURL generates a Shopify pagination URL.
func BuildPageURL(pageNumber int) string {
	// Parse the base URL.
	parsedURL, err := url.Parse(BaseURL)
	if err != nil {
		Logger.Fatalf("Invalid base URL: %v", err)
	}

	// Retrieve the existing query parameters.
	queryParameters := parsedURL.Query()

	// Set the pagination parameter.
	queryParameters.Set("page_7e71d118", strconv.Itoa(pageNumber))

	// Set the Shopify section identifier.
	queryParameters.Set("section_id", SectionID)

	// Encode the query parameters.
	parsedURL.RawQuery = queryParameters.Encode()

	// Return the complete URL.
	return parsedURL.String()
}

// FetchHTMLDocument downloads and returns an HTML document.
func FetchHTMLDocument(contextWithCancellation context.Context, pageURL string) ([]byte, error) {
	// Log the requested URL.
	Logger.Printf("HTTP GET: %s", pageURL)

	// Create a context-aware HTTP request.
	request, err := http.NewRequestWithContext(contextWithCancellation, http.MethodGet, pageURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	// Set the supplied browser user agent.
	request.Header.Set("User-Agent", BrowserUserAgent)

	// Set the expected response content types.
	request.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	// Set the preferred language.
	request.Header.Set("Accept-Language", "en-US,en;q=0.9")

	// Execute the HTTP request.
	response, err := HTTPClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("execute request: %w", err)
	}

	// Ensure that the response body is closed.
	defer response.Body.Close()

	// Log the HTTP status.
	Logger.Printf("HTTP STATUS: %s", response.Status)

	// Reject unsuccessful HTTP responses.
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected HTTP status: %s", response.Status)
	}

	// Read at most the configured HTML size plus one byte.
	htmlDocument, err := io.ReadAll(io.LimitReader(response.Body, MaximumHTMLSize+1))
	if err != nil {
		return nil, fmt.Errorf("read HTML response: %w", err)
	}

	// Reject unexpectedly large HTML documents.
	if len(htmlDocument) > MaximumHTMLSize {
		return nil, fmt.Errorf("HTML document exceeds %d bytes", MaximumHTMLSize)
	}

	// Log the number of received HTML bytes.
	Logger.Printf("HTML SIZE: %d bytes", len(htmlDocument))

	// Return the downloaded HTML document.
	return htmlDocument, nil
}

// ExtractEnglishPDFURLs extracts unique English PDF links from HTML.
func ExtractEnglishPDFURLs(htmlDocument []byte, pageURL string) ([]string, error) {
	// Convert the HTML document into a string.
	htmlContent := string(htmlDocument)

	// Find all anchor elements.
	anchorTags := AnchorTagPattern.FindAllString(htmlContent, -1)

	// Initialize the PDF URL collection.
	pdfURLs := make([]string, 0)

	// Track duplicate PDF URLs.
	uniqueURLs := make(map[string]bool)

	// Log the number of discovered anchor elements.
	Logger.Printf("HTML ANCHORS FOUND: %d", len(anchorTags))

	// Parse every anchor element.
	for _, anchorTag := range anchorTags {
		// Extract the href attribute.
		hrefMatches := HrefAttributePattern.FindStringSubmatch(anchorTag)

		// Ignore anchor elements without href attributes.
		if len(hrefMatches) < 3 {
			continue
		}

		// Retrieve the href value.
		href := strings.TrimSpace(hrefMatches[2])

		// Remove surrounding quotation marks.
		href = strings.Trim(href, `"'`)

		// Decode HTML entities.
		href = html.UnescapeString(href)

		// Ignore empty links.
		if href == "" {
			continue
		}

		// Parse the link.
		parsedPDFURL, err := url.Parse(href)
		if err != nil {
			Logger.Printf("INVALID URL: %s", href)
			continue
		}

		// Resolve relative URLs against the current page.
		resolvedPDFURL := mustParseURL(pageURL).ResolveReference(parsedPDFURL)

		// Ignore non-HTTP and non-HTTPS URLs.
		if resolvedPDFURL.Scheme != "http" && resolvedPDFURL.Scheme != "https" {
			continue
		}

		// Accept only paths ending with -en.pdf.
		if !strings.HasSuffix(strings.ToLower(resolvedPDFURL.Path), "-en.pdf") {
			continue
		}

		// Normalize the URL by removing its fragment.
		resolvedPDFURL.Fragment = ""

		// Convert the URL to a string.
		pdfURL := resolvedPDFURL.String()

		// Ignore duplicate URLs.
		if uniqueURLs[pdfURL] {
			continue
		}

		// Mark this URL as discovered.
		uniqueURLs[pdfURL] = true

		// Append the URL to the results.
		pdfURLs = append(pdfURLs, pdfURL)

		// Log the discovered PDF.
		Logger.Printf("PDF FOUND: %s", pdfURL)
	}

	// Return all discovered PDF URLs.
	return pdfURLs, nil
}

// mustParseURL parses a URL that is expected to be valid.
func mustParseURL(rawURL string) *url.URL {
	// Parse the provided URL.
	parsedURL, err := url.Parse(rawURL)

	// Terminate if an internally generated URL is invalid.
	if err != nil {
		Logger.Fatalf("Invalid internally generated URL: %v", err)
	}

	// Return the parsed URL.
	return parsedURL
}

// GenerateSafeFilename creates a filename containing only permitted characters.
func GenerateSafeFilename(pdfURL string) (string, error) {
	// Parse the original PDF URL.
	parsedURL, err := url.Parse(pdfURL)
	if err != nil {
		return "", fmt.Errorf("parse PDF URL: %w", err)
	}

	// Extract the filename from the URL path without its query parameters.
	originalFilename := filepath.Base(parsedURL.Path)

	// Convert the filename to lowercase.
	originalFilename = strings.ToLower(originalFilename)

	// Verify that the original filename ends with -en.pdf.
	if !strings.HasSuffix(originalFilename, "-en.pdf") {
		return "", fmt.Errorf("filename does not end with -en.pdf")
	}

	// Remove the PDF extension.
	filenameWithoutExtension := strings.TrimSuffix(originalFilename, ".pdf")

	// Convert hyphens into underscores.
	filenameWithoutExtension = strings.ReplaceAll(filenameWithoutExtension, "-", "_")

	// Replace invalid characters with underscores.
	filenameWithoutExtension = InvalidFilenameCharacters.ReplaceAllString(filenameWithoutExtension, "_")

	// Collapse consecutive underscores.
	filenameWithoutExtension = RepeatedUnderscores.ReplaceAllString(filenameWithoutExtension, "_")

	// Remove leading and trailing underscores.
	filenameWithoutExtension = strings.Trim(filenameWithoutExtension, "_")

	// Reject filenames that become empty.
	if filenameWithoutExtension == "" {
		return "", fmt.Errorf("filename is empty after sanitization")
	}

	// Append the PDF extension.
	safeFilename := filenameWithoutExtension + ".pdf"

	// Log the filename transformation.
	Logger.Printf("FILENAME: %s -> %s", originalFilename, safeFilename)

	// Return the sanitized filename.
	return safeFilename, nil
}

// FileExists determines whether a regular file already exists.
func FileExists(filePath string) bool {
	// Retrieve filesystem information.
	fileInformation, err := os.Stat(filePath)

	// Return false if the file does not exist.
	if err != nil {
		return false
	}

	// Confirm that the existing path is a regular file.
	return fileInformation.Mode().IsRegular()
}

// ProcessPDFJobs executes download jobs using a worker pool.
func ProcessPDFJobs(contextWithCancellation context.Context, pdfJobs []PDFJob) {
	// Create a channel for distributing download jobs.
	jobChannel := make(chan PDFJob)

	// Create a buffered channel for collecting download results.
	resultChannel := make(chan DownloadResult, len(pdfJobs))

	// Initialize the worker synchronization group.
	var workerWaitGroup sync.WaitGroup

	// Start the configured number of download workers.
	for workerNumber := 1; workerNumber <= MaximumConcurrentDownloads; workerNumber++ {
		// Increment the worker synchronization counter.
		workerWaitGroup.Add(1)

		// Start an individual download worker.
		go func(workerID int) {
			// Decrement the worker counter when the worker exits.
			defer workerWaitGroup.Done()

			// Log worker startup.
			Logger.Printf("WORKER %d STARTED", workerID)

			// Process jobs until the channel closes or cancellation occurs.
			for {
				// Stop immediately when cancellation is requested.
				if contextWithCancellation.Err() != nil {
					Logger.Printf("WORKER %d STOPPING: cancellation requested", workerID)
					return
				}

				// Retrieve the next job.
				select {
				case <-contextWithCancellation.Done():
					Logger.Printf("WORKER %d STOPPING", workerID)
					return

				case pdfJob, channelOpen := <-jobChannel:
					// Exit when the job channel is closed.
					if !channelOpen {
						Logger.Printf("WORKER %d FINISHED", workerID)
						return
					}

					// Log the current download.
					Logger.Printf("WORKER %d DOWNLOADING: %s", workerID, pdfJob.Filename)

					// Download the requested PDF.
					downloadResult := DownloadPDF(contextWithCancellation, pdfJob)

					// Attach the original URL to the result.
					downloadResult.URL = pdfJob.URL

					// Attach the destination filename to the result.
					downloadResult.Filename = pdfJob.Filename

					// Send the result to the collector.
					resultChannel <- downloadResult
				}
			}
		}(workerNumber)
	}

	// Schedule jobs for the available workers.
	go func() {
		// Ensure that the job channel is closed after scheduling.
		defer close(jobChannel)

		// Iterate through all collected jobs.
		for _, pdfJob := range pdfJobs {
			// Stop scheduling when cancellation is requested.
			select {
			case <-contextWithCancellation.Done():
				Logger.Println("JOB SCHEDULER: cancellation requested")
				return

			case jobChannel <- pdfJob:
				// Log successful job scheduling.
				Logger.Printf("JOB SCHEDULED: %s", pdfJob.Filename)
			}
		}
	}()

	// Wait until every worker has finished.
	go func() {
		// Wait for all download workers.
		workerWaitGroup.Wait()

		// Close the results channel.
		close(resultChannel)
	}()

	// Collect all worker results.
	for downloadResult := range resultChannel {
		// Process unsuccessful download results.
		if downloadResult.Err != nil {
			Logger.Printf("DOWNLOAD FAILED: %s: %v", downloadResult.Filename, downloadResult.Err)
			Statistics.Failed.Add(1)
			continue
		}

		// Process skipped download results.
		if downloadResult.Skipped {
			Statistics.Skipped.Add(1)
			continue
		}

		// Increment the successful download counter.
		Statistics.Downloaded.Add(1)

		// Record the total downloaded bytes.
		Statistics.Bytes.Add(downloadResult.Bytes)

		// Log successful downloads.
		Logger.Printf("DOWNLOAD SUCCESS: %s (%d bytes)", downloadResult.Filename, downloadResult.Bytes)
	}
}

// DownloadPDF downloads and atomically saves a PDF.
func DownloadPDF(contextWithCancellation context.Context, pdfJob PDFJob) DownloadResult {
	// Construct the destination file path.
	destinationPath := filepath.Join(DownloadDirectory, pdfJob.Filename)

	// Check whether the file already exists.
	if FileExists(destinationPath) {
		Logger.Printf("SKIPPING EXISTING FILE: %s", destinationPath)
		return DownloadResult{Skipped: true}
	}

	// Attempt the download with retries.
	for attemptNumber := 1; attemptNumber <= MaximumRetryAttempts; attemptNumber++ {
		// Stop immediately if the application is cancelled.
		if contextWithCancellation.Err() != nil {
			return DownloadResult{Err: contextWithCancellation.Err()}
		}

		// Log the current download attempt.
		Logger.Printf("DOWNLOAD ATTEMPT %d/%d: %s", attemptNumber, MaximumRetryAttempts, pdfJob.URL)

		// Execute one download attempt.
		downloadedBytes, err := DownloadPDFAttempt(contextWithCancellation, pdfJob.URL, destinationPath)

		// Return immediately when the download succeeds.
		if err == nil {
			return DownloadResult{Bytes: downloadedBytes}
		}

		// Log the failure.
		Logger.Printf("DOWNLOAD ATTEMPT FAILED: %v", err)

		// Stop retrying when the maximum attempts are reached.
		if attemptNumber == MaximumRetryAttempts {
			return DownloadResult{Err: err}
		}

		// Calculate exponential backoff.
		retryDelay := InitialRetryDelay * time.Duration(1<<(attemptNumber-1))

		// Log the retry delay.
		Logger.Printf("RETRYING IN %s", retryDelay)

		// Wait before attempting the download again.
		select {
		case <-contextWithCancellation.Done():
			return DownloadResult{Err: contextWithCancellation.Err()}

		case <-time.After(retryDelay):
			// Continue to the next download attempt.
		}
	}

	// Return an unexpected retry failure.
	return DownloadResult{Err: errors.New("download attempts exhausted")}
}

// DownloadPDFAttempt performs one complete PDF download attempt.
func DownloadPDFAttempt(contextWithCancellation context.Context, pdfURL string, destinationPath string) (int64, error) {
	// Create a context-aware GET request.
	request, err := http.NewRequestWithContext(contextWithCancellation, http.MethodGet, pdfURL, nil)
	if err != nil {
		return 0, fmt.Errorf("create download request: %w", err)
	}

	// Set the supplied browser user agent.
	request.Header.Set("User-Agent", BrowserUserAgent)

	// Set the expected PDF content types.
	request.Header.Set("Accept", "application/pdf,*/*;q=0.8")

	// Set the preferred language.
	request.Header.Set("Accept-Language", "en-US,en;q=0.9")

	// Execute the HTTP request.
	response, err := HTTPClient.Do(request)
	if err != nil {
		return 0, fmt.Errorf("execute download request: %w", err)
	}

	// Ensure that the response body is closed.
	defer response.Body.Close()

	// Log the download response status.
	Logger.Printf("DOWNLOAD HTTP STATUS: %s", response.Status)

	// Reject unsuccessful HTTP responses.
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("unexpected HTTP status: %s", response.Status)
	}

	// Log the response content type.
	Logger.Printf("DOWNLOAD CONTENT TYPE: %s", response.Header.Get("Content-Type"))

	// Log the expected response size when available.
	Logger.Printf("DOWNLOAD CONTENT LENGTH: %d", response.ContentLength)

	// Create a temporary file inside the destination directory.
	temporaryFile, err := os.CreateTemp(DownloadDirectory, ".netum-download-*.tmp")
	if err != nil {
		return 0, fmt.Errorf("create temporary file: %w", err)
	}

	// Retrieve the temporary filename.
	temporaryFilePath := temporaryFile.Name()

	// Track whether the temporary file has been successfully renamed.
	downloadCompleted := false

	// Ensure temporary resources are cleaned up.
	defer func() {
		// Close the temporary file.
		temporaryFile.Close()

		// Remove incomplete temporary downloads.
		if !downloadCompleted {
			if err := os.Remove(temporaryFilePath); err != nil && !os.IsNotExist(err) {
				Logger.Printf("WARNING: Unable to remove temporary file: %v", err)
			}
		}
	}()

	// Copy the HTTP response into the temporary file.
	downloadedBytes, err := io.Copy(temporaryFile, response.Body)
	if err != nil {
		return 0, fmt.Errorf("write PDF contents: %w", err)
	}

	// Reject empty downloads.
	if downloadedBytes == 0 {
		return 0, errors.New("downloaded file is empty")
	}

	// Log the number of downloaded bytes.
	Logger.Printf("RECEIVED: %d bytes", downloadedBytes)

	// Read the first five bytes of the downloaded file.
	pdfSignature := make([]byte, 5)

	// Read the PDF signature from the temporary file.
	if _, err := temporaryFile.ReadAt(pdfSignature, 0); err != nil {
		return 0, fmt.Errorf("read PDF signature: %w", err)
	}

	// Validate the PDF file signature.
	if string(pdfSignature) != "%PDF-" {
		return 0, errors.New("downloaded content does not have a valid PDF signature")
	}

	// Log successful PDF validation.
	Logger.Println("PDF SIGNATURE VALIDATED.")

	// Synchronize downloaded data to disk.
	if err := temporaryFile.Sync(); err != nil {
		return 0, fmt.Errorf("synchronize temporary file: %w", err)
	}

	// Close the temporary file before renaming it.
	if err := temporaryFile.Close(); err != nil {
		return 0, fmt.Errorf("close temporary file: %w", err)
	}

	// Atomically move the completed file into its final location.
	if err := os.Rename(temporaryFilePath, destinationPath); err != nil {
		return 0, fmt.Errorf("rename downloaded file: %w", err)
	}

	// Mark the download as successfully completed.
	downloadCompleted = true

	// Log the final destination.
	Logger.Printf("SAVED PDF: %s", destinationPath)

	// Return the number of downloaded bytes.
	return downloadedBytes, nil
}

// PrintStatistics logs the final scraper statistics.
func PrintStatistics() {
	// Print the summary separator.
	Logger.Println("========================================")

	// Print the final execution summary.
	Logger.Println("SCRAPER EXECUTION SUMMARY")

	// Print the total discovered PDFs.
	Logger.Printf("PDFs discovered: %d", Statistics.Discovered.Load())

	// Print the successful downloads.
	Logger.Printf("PDFs downloaded: %d", Statistics.Downloaded.Load())

	// Print the skipped downloads.
	Logger.Printf("PDFs skipped: %d", Statistics.Skipped.Load())

	// Print the failed operations.
	Logger.Printf("Failed operations: %d", Statistics.Failed.Load())

	// Print the total downloaded bytes.
	Logger.Printf("Total downloaded: %s", FormatBytes(Statistics.Bytes.Load()))

	// Print the summary separator.
	Logger.Println("========================================")
}

// FormatBytes converts a byte count into a human-readable size.
func FormatBytes(numberOfBytes int64) string {
	// Return bytes directly for small values.
	if numberOfBytes < 1024 {
		return fmt.Sprintf("%d B", numberOfBytes)
	}

	// Convert bytes into kilobytes.
	if numberOfBytes < 1024*1024 {
		return fmt.Sprintf("%.2f KB", float64(numberOfBytes)/1024)
	}

	// Convert bytes into megabytes.
	if numberOfBytes < 1024*1024*1024 {
		return fmt.Sprintf("%.2f MB", float64(numberOfBytes)/(1024*1024))
	}

	// Convert bytes into gigabytes.
	return fmt.Sprintf("%.2f GB", float64(numberOfBytes)/(1024*1024*1024))
}

// HashString generates a deterministic SHA-256 hash for a string.
func HashString(value string) string {
	// Calculate the SHA-256 digest.
	hash := sha256.Sum256([]byte(value))

	// Return the hexadecimal representation.
	return hex.EncodeToString(hash[:])
}
