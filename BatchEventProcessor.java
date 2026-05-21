import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BatchEventProcessor {

    // Configuration
    private static final int MAX_EVENTS_PER_BATCH = 100;
    private static final long BATCH_WINDOW_MS = 5_000; // 5 seconds
    private static final int MAX_FLUSHES_PER_SECOND = 10;
    private static final int MAX_RETRIES = 3;

    // Data structures
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<String>> partnerEvents = new ConcurrentHashMap<>();
    
    // Scheduler for time-based flush
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    
    // Global rate limiter for flushes (Token Bucket style)
    private final Semaphore flushSemaphore = new Semaphore(MAX_FLUSHES_PER_SECOND);
    private final ScheduledExecutorService rateRefillScheduler = Executors.newScheduledThreadPool(1);
    
    // Executor for actual flush operations (keeps main threads responsive)
    private final ExecutorService flushExecutor = Executors.newFixedThreadPool(8);
    
    // Lock to coordinate size-based immediate flushes
    private final ReentrantLock flushCoordinationLock = new ReentrantLock();

    public BatchEventProcessor() {
        startPeriodicFlush();
        startRateRefill();
    }

    /**
     * Add an event for a partner
     */
    public void addEvent(String partnerId, String event) {
        if (partnerId == null || event == null) return;

        ConcurrentLinkedQueue<String> events = partnerEvents.computeIfAbsent(partnerId,
                k -> new ConcurrentLinkedQueue<>());

        events.offer(event);

        // Check if we hit the size threshold
        if (events.size() >= MAX_EVENTS_PER_BATCH) {
            triggerImmediateFlush(partnerId);
        }
    }

    private void triggerImmediateFlush(String partnerId) {
        // Avoid too many concurrent flush attempts
        if (flushCoordinationLock.tryLock()) {
            try {
                flushPartner(partnerId);
            } finally {
                flushCoordinationLock.unlock();
            }
        }
    }

    private void startPeriodicFlush() {
        scheduler.scheduleAtFixedRate(this::flushAllPartners, 
                BATCH_WINDOW_MS, BATCH_WINDOW_MS, TimeUnit.MILLISECONDS);
    }

    private void startRateRefill() {
        // Refill semaphore every 100ms for smooth 10/sec rate
        rateRefillScheduler.scheduleAtFixedRate(() -> {
            // Add tokens gradually
            for (int i = 0; i < MAX_FLUSHES_PER_SECOND / 10; i++) {
                if (flushSemaphore.availablePermits() < MAX_FLUSHES_PER_SECOND) {
                    flushSemaphore.release();
                }
            }
        }, 100, 100, TimeUnit.MILLISECONDS);
    }

    private void flushAllPartners() {
        for (String partnerId : partnerEvents.keySet()) {
            flushPartner(partnerId);
        }
    }

    private void flushPartner(String partnerId) {
        ConcurrentLinkedQueue<String> events = partnerEvents.get(partnerId);
        if (events == null || events.isEmpty()) return;

        // Try to acquire rate limit token
        if (!flushSemaphore.tryAcquire()) {
            // Could not flush now due to rate limit - will be picked up in next periodic cycle
            return;
        }

        // Drain the batch
        List<String> batch = new ArrayList<>(MAX_EVENTS_PER_BATCH);
        events.drainTo(batch, MAX_EVENTS_PER_BATCH);

        if (batch.isEmpty()) {
            flushSemaphore.release(); // return token
            return;
        }

        // Submit flush asynchronously
        flushExecutor.submit(() -> performFlushWithRetry(partnerId, batch));
    }

    private void performFlushWithRetry(String partnerId, List<String> batch) {
        int attempt = 0;
        Exception lastException = null;

        while (attempt <= MAX_RETRIES) {
            try {
                // TODO: Replace with your actual flush logic
                flushToPartner(partnerId, batch);
                System.out.printf("✓ Flushed %d events for partner %s (attempt %d)%n", 
                        batch.size(), partnerId, attempt + 1);
                return; // Success
            } catch (Exception e) {
                lastException = e;
                attempt++;
                if (attempt <= MAX_RETRIES) {
                    System.err.printf("Flush failed for %s (attempt %d/%d): %s%n", 
                            partnerId, attempt, MAX_RETRIES + 1, e.getMessage());
                    try {
                        Thread.sleep(100L * attempt); // backoff
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }

        // All retries failed
        System.err.printf("✗ Failed to flush %d events for partner %s after %d attempts: %s%n", 
                batch.size(), partnerId, MAX_RETRIES + 1, lastException.getMessage());
        
        // Optional: Put failed batch back or send to DLQ
    }

    /**
     * Your actual flush implementation goes here
     */
    private void flushToPartner(String partnerId, List<String> batch) throws Exception {
        // Example: Call external API, write to DB, send to Kafka, etc.
        // Simulate work
        Thread.sleep(20); // simulate network call
        
        // Uncomment to test failure
        // if (Math.random() < 0.1) throw new RuntimeException("Simulated failure");
        
        // Process the batch (e.g., group by apparel/footwear etc.)
    }

    /**
     * Shutdown gracefully
     */
    public void shutdown() {
        scheduler.shutdown();
        rateRefillScheduler.shutdown();
        flushExecutor.shutdown();
        try {
            flushExecutor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Final flush of remaining events
        flushAllPartners();
    }

    // For testing/demo
    public static void main(String[] args) throws InterruptedException {
        BatchEventProcessor processor = new BatchEventProcessor();

        // Simulate multiple threads adding events
        ExecutorService ingestors = Executors.newFixedThreadPool(10);
        
        for (int i = 0; i < 500; i++) {
            final String partner = "partner-" + (i % 5); // 5 partners
            final String event = "event-" + i + "-apparel";
            ingestors.submit(() -> processor.addEvent(partner, event));
        }

        Thread.sleep(15_000);
        processor.shutdown();
        ingestors.shutdown();
    }
}