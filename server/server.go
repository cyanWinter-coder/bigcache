package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/allegro/bigcache/v3"
)

const (
	// base HTTP paths.
	apiVersion  = "v1"
	apiBasePath = "/api/" + apiVersion + "/"

	// path to cache.
	cachePath      = apiBasePath + "cache/"
	statsPath      = apiBasePath + "stats"
	cacheClearPath = apiBasePath + "cache/clear"
	// server version.
	version = "1.0.0"

	// defaultShutdownTimeout bounds how long shutdown waits for in-flight
	// operations before giving up and reporting an explicit error.
	defaultShutdownTimeout = 30 * time.Second
)

var (
	port    int
	logfile string
	ver     bool

	maxInFlight     int
	shutdownTimeout time.Duration

	// cache-specific settings.
	cache  *bigcache.BigCache
	config = bigcache.Config{}

	// lifecycle gates request admission and coordinates graceful shutdown.
	// Initialised with conservative defaults so package-level handler tests
	// work without booting main; main rebuilds it from the CLI flags.
	lifecycle = newRequestLifecycle(1024)
)

func init() {
	flag.BoolVar(&config.Verbose, "v", false, "Verbose logging.")
	flag.IntVar(&config.Shards, "shards", 1024, "Number of shards for the cache.")
	flag.IntVar(&config.MaxEntriesInWindow, "maxInWindow", 1000*10*60, "Used only in initial memory allocation.")
	flag.DurationVar(&config.LifeWindow, "lifetime", 100000*100000*60, "Lifetime of each cache object.")
	flag.IntVar(&config.HardMaxCacheSize, "max", 8192, "Maximum amount of data in the cache in MB.")
	flag.IntVar(&config.MaxEntrySize, "maxShardEntrySize", 500, "The maximum size of each object stored in a shard. Used only in initial memory allocation.")
	flag.IntVar(&port, "port", 9090, "The port to listen on.")
	flag.StringVar(&logfile, "logfile", "", "Location of the logfile.")
	flag.BoolVar(&ver, "version", false, "Print server version.")
	flag.IntVar(&maxInFlight, "maxInflight", 1024, "Maximum number of in-flight cache operations.")
	flag.DurationVar(&shutdownTimeout, "shutdownTimeout", defaultShutdownTimeout, "Maximum time to wait for in-flight operations to finish on shutdown.")
}

func main() {
	flag.Parse()

	if ver {
		fmt.Printf("BigCache HTTP Server v%s", version)
		os.Exit(0)
	}

	var logger *log.Logger

	if logfile == "" {
		logger = log.New(os.Stdout, "", log.LstdFlags)
	} else {
		f, err := os.OpenFile(logfile, os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			panic(err)
		}
		logger = log.New(f, "", log.LstdFlags)
	}

	var err error
	cache, err = bigcache.New(context.Background(), config)
	if err != nil {
		logger.Fatal(err)
	}

	logger.Print("cache initialised.")

	lifecycle = newRequestLifecycle(maxInFlight)

	// let the middleware log.
	http.Handle(cacheClearPath, serviceLoader(cacheClearHandler(), requestMetrics(logger)))
	http.Handle(cachePath, serviceLoader(cacheIndexHandler(), requestMetrics(logger)))
	http.Handle(statsPath, serviceLoader(statsIndexHandler(), requestMetrics(logger)))

	strPort := ":" + strconv.Itoa(port)
	srv := &http.Server{
		Addr:    strPort,
		Handler: http.DefaultServeMux,
	}

	// Shutdown is signal-driven: SIGINT/SIGTERM start a graceful stop.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	serveErr := make(chan error, 1)
	go func() {
		logger.Printf("starting server on :%d", port)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("ListenAndServe: %s", err)
		}
	case sig := <-stop:
		logger.Printf("received %s, shutting down.", sig)
		shutdown(logger, srv)
	}
}

// shutdown stops the server in a defined order:
//  1. close the lifecycle gate so no new request can reach the cache,
//  2. stop accepting connections and idle keep-alives via srv.Shutdown,
//  3. wait, bounded by shutdownTimeout, for in-flight operations to drain,
//  4. close the cache only after nothing can touch it anymore.
//
// A timeout produces an explicit error instead of a silent hang.
func shutdown(logger *log.Logger, srv *http.Server) {
	// 1. reject late requests immediately and wake every blocked waiter.
	lifecycle.markClosing()

	// 2. stop the listener and wait for handlers already running under the
	//    HTTP server's own tracking to finish.
	httpCtx, httpCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer httpCancel()
	if err := srv.Shutdown(httpCtx); err != nil {
		logger.Printf("http shutdown did not finish within %s: %s", shutdownTimeout, err)
	}

	// 3. drain the bounded set of operations admitted through our gate. The
	//    same deadline style gives an explicit error on timeout.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer drainCancel()
	if err := lifecycle.await(drainCtx); err != nil {
		logger.Printf("in-flight operations did not finish within %s: %s", shutdownTimeout, err)
		// Force stuck connections closed so the process can still exit.
		if cerr := srv.Close(); cerr != nil {
			logger.Printf("forced server close error: %s", cerr)
		}
	}

	// 4. nothing can reach the cache now; safe to close.
	if err := cache.Close(); err != nil {
		logger.Printf("cache close error: %s", err)
	}
	logger.Print("server stopped.")
}
