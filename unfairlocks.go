package main

import (
	"flag"
	"fmt"
	"os"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

type counterMap interface {
	increment(id string)
}

type mutexMapCounter struct {
	mu sync.Mutex
	m  map[string]int
}

func newMutexMapCounter() *mutexMapCounter {
	return &mutexMapCounter{
		m: make(map[string]int),
	}
}

func (c *mutexMapCounter) increment(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[id]++
}

type rwMutexMapAtomicCounter struct {
	mu sync.RWMutex
	m  map[string]*atomic.Int64
}

func newRWMutexMapAtomicCounter() *rwMutexMapAtomicCounter {
	return &rwMutexMapAtomicCounter{
		m: make(map[string]*atomic.Int64),
	}
}

func (c *rwMutexMapAtomicCounter) increment(id string) {
	c.mu.RLock()
	counter := c.m[id]
	if counter != nil {
		// Fast path: increment while holding read lock so Flush() does not drop any increments
		// keep holding read lock: don't want flush to drop any increments
		counter.Add(1)
		c.mu.RUnlock()
		return
	}
	c.mu.RUnlock()

	// allocate a new counter
	newCounter := &atomic.Int64{}
	newCounter.Store(1)

	c.mu.Lock()
	// check again
	counter = c.m[id]
	if counter != nil {
		// race: Increment the existing counter
		counter.Add(1)
		c.mu.Unlock()
		return
	}

	// store the new counter
	c.m[id] = newCounter
	c.mu.Unlock()
}

func main() {
	enableTrace := flag.Bool("trace", false, "Enable Go execution tracing for one iteration of each test")
	tracePrefix := flag.String("trace-prefix", "trace", "Prefix for trace output files")
	requestsToRun := flag.Int("requests", 100000, "Number of requests to run in each trial")
	numRequestGoroutines := flag.Int("goroutines", 50, "Number of goroutines to create for each request")
	numTrials := flag.Int("trials", 5, "Number of trials to run")
	maxConcurrentRequests := flag.Int("max-concurrent", 1000, "Maximum number of concurrent requests")
	incrementDelayPrintThreshold := flag.Duration("increment-delay-print-threshold", 150*time.Millisecond, "Print when increment takes longer than this threshold")
	flag.Parse()

	fmt.Printf("running %d trials with %d requests each; maxConcurrentRequests=%d ...\n",
		*numTrials, *requestsToRun, *maxConcurrentRequests)

	mc := newMutexMapCounter()

	fmt.Println("\n=== mutexMapCounter ===")
	for i := 0; i < *numTrials; i++ {
		// Enable tracing for the first iteration if requested
		if *enableTrace && i == 0 {
			tracefile := fmt.Sprintf("%s-mutex-%d.trace", *tracePrefix, i)
			f, err := os.Create(tracefile)
			if err != nil {
				panic(fmt.Sprintf("failed to create trace file: %v", err))
			}
			if err := trace.Start(f); err != nil {
				f.Close()
				panic(fmt.Sprintf("failed to start trace: %v", err))
			}
			fmt.Printf("Starting trace: %s\n", tracefile)
		}

		start := time.Now()
		doTrial(mc, *requestsToRun, *numRequestGoroutines, *maxConcurrentRequests, *incrementDelayPrintThreshold)
		duration := time.Since(start)
		fmt.Printf("Trial %d duration: %s max concurrent requests: %d num requests: %d\n",
			i, duration, *maxConcurrentRequests, *requestsToRun)

		// Stop tracing after the first iteration if it was enabled
		if *enableTrace && i == 0 {
			trace.Stop()
			fmt.Println("Trace stopped")
		}
	}

	mc2 := newRWMutexMapAtomicCounter()

	fmt.Println("\n=== rwMutexMapAtomicCounter ===")
	for i := 0; i < *numTrials; i++ {
		// Enable tracing for the first iteration if requested
		if *enableTrace && i == 0 {
			tracefile := fmt.Sprintf("%s-rwmutex-%d.trace", *tracePrefix, i)
			f, err := os.Create(tracefile)
			if err != nil {
				panic(fmt.Sprintf("failed to create trace file: %v", err))
			}
			if err := trace.Start(f); err != nil {
				f.Close()
				panic(fmt.Sprintf("failed to start trace: %v", err))
			}
			fmt.Printf("Starting trace: %s\n", tracefile)
		}

		start := time.Now()
		doTrial(mc2, *requestsToRun, *numRequestGoroutines, *maxConcurrentRequests, *incrementDelayPrintThreshold)
		duration := time.Since(start)
		fmt.Printf("Trial %d duration: %s max concurrent requests: %d num requests: %d\n",
			i, duration, *maxConcurrentRequests, *requestsToRun)

		// Stop tracing after the first iteration if it was enabled
		if *enableTrace && i == 0 {
			trace.Stop()
			fmt.Println("Trace stopped")
		}
	}
}

func doTrial(mc counterMap, requestsToRun int, numRequestGoroutines int, maxConcurrentRequests int, incrementDelayPrintThreshold time.Duration) {
	// execute requestsToRun requests in separate goroutines
	eg := errgroup.Group{}
	eg.SetLimit(maxConcurrentRequests)
	for i := 0; i < requestsToRun; i++ {
		eg.Go(func() error {
			doOneRequest(mc, numRequestGoroutines, incrementDelayPrintThreshold)
			return nil
		})
	}
	err := eg.Wait()
	if err != nil {
		panic(err)
	}
}

func doOneRequest(mc counterMap, numRequestGoroutines int, incrementDelayPrintThreshold time.Duration) {
	wg := sync.WaitGroup{}
	wg.Add(numRequestGoroutines)
	busyLoopOutput := atomic.Int64{}
	for i := 0; i < numRequestGoroutines; i++ {
		shardId := fmt.Sprintf("shard-%d", i)
		go func() {
			defer wg.Done()
			// do a shard of work: this is a just busy loop to just waste some CPU
			busyWork := 2
			for i := 0; i < len(shardId); i++ {
				busyWork += (i * busyWork) + i
			}
			// just to make sure the compiler can't optimize this away
			busyLoopOutput.Store(int64(busyWork))

			// increment the contended map at the very end of each goroutine
			incrementStart := time.Now()
			mc.increment(shardId)
			incrementDuration := time.Since(incrementStart)
			if incrementDuration > incrementDelayPrintThreshold {
				fmt.Printf("Shard %s increment duration: %s\n", shardId, incrementDuration)
			}
		}()
	}
	wg.Wait()
}
