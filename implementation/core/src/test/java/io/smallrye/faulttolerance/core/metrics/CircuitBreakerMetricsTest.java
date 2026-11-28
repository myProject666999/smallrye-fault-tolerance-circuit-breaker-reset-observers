package io.smallrye.faulttolerance.core.metrics;

import static io.smallrye.faulttolerance.core.FaultToleranceContextUtil.sync;
import static io.smallrye.faulttolerance.core.Invocation.invocation;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreakerEvents;
import io.smallrye.faulttolerance.core.stopwatch.TestStopwatch;
import io.smallrye.faulttolerance.core.timer.TestTimer;
import io.smallrye.faulttolerance.core.util.SetBasedExceptionDecision;
import io.smallrye.faulttolerance.core.util.SetOfThrowables;
import io.smallrye.faulttolerance.core.util.TestException;
import io.smallrye.faulttolerance.core.util.TimeSource;

public class CircuitBreakerMetricsTest {
    private static final SetOfThrowables testException = SetOfThrowables.create(TestException.class);

    private FakeTimeSource time;
    private TestStopwatch stopwatch;
    private TestTimer timer;
    private MockMetricsRecorder metrics;

    private CircuitBreaker<String> circuitBreaker;
    private MetricsCollector<String> collector;

    @BeforeEach
    public void setUp() {
        time = new FakeTimeSource();
        stopwatch = new TestStopwatch();
        timer = new TestTimer();
        metrics = new MockMetricsRecorder();

        circuitBreaker = new CircuitBreaker<>(invocation(), "test invocation",
                new SetBasedExceptionDecision(testException, SetOfThrowables.EMPTY, false),
                5000, 1, 1.0, 1, stopwatch, timer);
        collector = new MetricsCollector<>(circuitBreaker, metrics, new MockMeteredOperation(), time);
        collector.observeCircuitBreaker(circuitBreaker);
    }

    private void fail() {
        assertThatThrownBy(collector.apply(sync(TestException::doThrow))::awaitBlocking)
                .isExactlyInstanceOf(TestException.class);
    }

    private void succeed() throws Throwable {
        collector.apply(sync(() -> "foobar")).awaitBlocking();
    }

    private void moveToHalfOpenViaTimer() {
        timer.executeSynchronously(timer.nextScheduledTask());
    }

    @Test
    public void timeAccountingUsesRealPreviousState() throws Throwable {
        time.setMillis(10_000);
        fail(); // closed -> open
        time.setMillis(15_000);
        moveToHalfOpenViaTimer(); // open -> half-open
        time.setMillis(16_000);
        fail(); // half-open -> open (failed probe)
        time.setMillis(21_000);
        moveToHalfOpenViaTimer(); // open -> half-open
        time.setMillis(23_000);
        succeed(); // half-open -> closed

        time.setMillis(30_000);
        assertThat(metrics.timeInClosed.getAsLong()).isEqualTo(MILLISECONDS.toNanos(17_000));
        assertThat(metrics.timeInOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(10_000));
        assertThat(metrics.timeInHalfOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(3_000));
        assertThat(metrics.isClosed.getAsBoolean()).isTrue();
        assertThat(metrics.isOpen.getAsBoolean()).isFalse();
        assertThat(metrics.isHalfOpen.getAsBoolean()).isFalse();
    }

    @Test
    public void resetIsVisibleInMetrics() {
        time.setMillis(10_000);
        fail(); // closed -> open
        assertThat(metrics.movedToOpen.get()).isEqualTo(1);

        time.setMillis(12_000);
        circuitBreaker.reset();

        time.setMillis(16_000);
        assertThat(metrics.isClosed.getAsBoolean()).isTrue();
        assertThat(metrics.isOpen.getAsBoolean()).isFalse();
        assertThat(metrics.isHalfOpen.getAsBoolean()).isFalse();

        time.setMillis(20_000);
        fail(); // closed -> open
        assertThat(metrics.movedToOpen.get()).isEqualTo(2);

        time.setMillis(25_000);
        assertThat(metrics.timeInClosed.getAsLong()).isEqualTo(MILLISECONDS.toNanos(18_000));
        assertThat(metrics.timeInOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(7_000));
        assertThat(metrics.timeInHalfOpen.getAsLong()).isEqualTo(0);
    }

    @Test
    public void resetInHalfOpenStateAccountsTimeToHalfOpen() {
        time.setMillis(10_000);
        fail(); // closed -> open
        time.setMillis(15_000);
        moveToHalfOpenViaTimer(); // open -> half-open
        time.setMillis(20_000);
        circuitBreaker.reset(); // half-open -> closed

        time.setMillis(25_000);
        assertThat(metrics.timeInClosed.getAsLong()).isEqualTo(MILLISECONDS.toNanos(15_000));
        assertThat(metrics.timeInOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(5_000));
        assertThat(metrics.timeInHalfOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(5_000));
    }

    @Test
    public void repeatedResetInClosedStateDoesNotAffectTimeAccounting() {
        time.setMillis(10_000);
        circuitBreaker.reset();
        circuitBreaker.reset();

        time.setMillis(20_000);
        assertThat(metrics.timeInClosed.getAsLong()).isEqualTo(MILLISECONDS.toNanos(20_000));
        assertThat(metrics.timeInOpen.getAsLong()).isEqualTo(0);
        assertThat(metrics.timeInHalfOpen.getAsLong()).isEqualTo(0);
        assertThat(metrics.movedToOpen.get()).isEqualTo(0);
    }

    @Test
    public void collectorCreatedWhenCircuitBreakerAlreadyOpenStartsInOpenState() {
        // a new collector is created while the circuit breaker is already open
        // (this happens e.g. when a shared `Guard` is used by two methods and the second
        // method's collector is only created on its first invocation)
        time.setMillis(10_000);
        fail(); // closed -> open

        time.setMillis(15_000);
        MockMetricsRecorder metrics2 = new MockMetricsRecorder();
        MetricsCollector<String> collector2 = new MetricsCollector<>(circuitBreaker, metrics2,
                new MockMeteredOperation(), time);
        collector2.observeCircuitBreaker(circuitBreaker);

        assertThat(metrics2.isClosed.getAsBoolean()).isFalse();
        assertThat(metrics2.isOpen.getAsBoolean()).isTrue();
        assertThat(metrics2.isHalfOpen.getAsBoolean()).isFalse();

        // both collectors report the same current state; time is accounted
        // from the moment of creation of each collector
        time.setMillis(20_000);
        assertThat(metrics2.timeInOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(5_000));
        assertThat(metrics2.timeInClosed.getAsLong()).isEqualTo(0);
        assertThat(metrics.timeInOpen.getAsLong()).isEqualTo(MILLISECONDS.toNanos(10_000));

        time.setMillis(25_000);
        circuitBreaker.reset();
        assertThat(metrics.isClosed.getAsBoolean()).isTrue();
        assertThat(metrics2.isClosed.getAsBoolean()).isTrue();
    }

    static class FakeTimeSource implements TimeSource {
        private final AtomicLong nanos = new AtomicLong();

        void setMillis(long millis) {
            nanos.set(MILLISECONDS.toNanos(millis));
        }

        @Override
        public long nanoTime() {
            return nanos.get();
        }
    }

    static class MockMeteredOperation implements MeteredOperation {
        @Override
        public boolean enabled() {
            return true;
        }

        @Override
        public boolean mayBeAsynchronous() {
            return false;
        }

        @Override
        public boolean hasBulkhead() {
            return false;
        }

        @Override
        public int bulkheadLimit() {
            return 0;
        }

        @Override
        public int bulkheadQueueSize() {
            return 0;
        }

        @Override
        public boolean hasCircuitBreaker() {
            return true;
        }

        @Override
        public long circuitBreakerDelay() {
            return 0;
        }

        @Override
        public int circuitBreakerRequestVolumeThreshold() {
            return 0;
        }

        @Override
        public double circuitBreakerFailureRatio() {
            return 0;
        }

        @Override
        public int circuitBreakerSuccessThreshold() {
            return 0;
        }

        @Override
        public boolean hasFallback() {
            return false;
        }

        @Override
        public boolean hasRateLimit() {
            return false;
        }

        @Override
        public int rateLimitLimit() {
            return 0;
        }

        @Override
        public long rateLimitWindow() {
            return 0;
        }

        @Override
        public long rateLimitMinSpacing() {
            return 0;
        }

        @Override
        public boolean hasRetry() {
            return false;
        }

        @Override
        public int retryMaxRetries() {
            return 0;
        }

        @Override
        public long retryMaxDuration() {
            return 0;
        }

        @Override
        public boolean hasTimeout() {
            return false;
        }

        @Override
        public long timeoutDuration() {
            return 0;
        }

        @Override
        public String name() {
            return "mock";
        }

        @Override
        public Object cacheKey() {
            return name();
        }
    }

    static class MockMetricsRecorder implements MetricsRecorder {
        volatile BooleanSupplier isClosed;
        volatile BooleanSupplier isOpen;
        volatile BooleanSupplier isHalfOpen;
        volatile LongSupplier timeInClosed;
        volatile LongSupplier timeInOpen;
        volatile LongSupplier timeInHalfOpen;
        final AtomicLong movedToOpen = new AtomicLong();

        @Override
        public void executionFinished(boolean succeeded, boolean fallbackDefined, boolean fallbackApplied,
                long duration) {
        }

        @Override
        public void retryAttempted() {
        }

        @Override
        public void retryValueReturned(boolean retried) {
        }

        @Override
        public void retryExceptionNotRetryable(boolean retried) {
        }

        @Override
        public void retryMaxRetriesReached(boolean retried) {
        }

        @Override
        public void retryMaxDurationReached(boolean retried) {
        }

        @Override
        public void timeoutFinished(boolean timedOut, long time) {
        }

        @Override
        public void circuitBreakerFinished(CircuitBreakerEvents.Result result) {
        }

        @Override
        public void circuitBreakerMovedToOpen() {
            movedToOpen.incrementAndGet();
        }

        @Override
        public void registerCircuitBreakerIsClosed(BooleanSupplier supplier) {
            isClosed = supplier;
        }

        @Override
        public void registerCircuitBreakerIsOpen(BooleanSupplier supplier) {
            isOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerIsHalfOpen(BooleanSupplier supplier) {
            isHalfOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInClosed(LongSupplier supplier) {
            timeInClosed = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInOpen(LongSupplier supplier) {
            timeInOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInHalfOpen(LongSupplier supplier) {
            timeInHalfOpen = supplier;
        }

        @Override
        public void bulkheadDecisionMade(boolean accepted) {
        }

        @Override
        public void registerBulkheadExecutionsRunning(LongSupplier supplier) {
        }

        @Override
        public void registerBulkheadExecutionsWaiting(LongSupplier supplier) {
        }

        @Override
        public void updateBulkheadRunningDuration(long time) {
        }

        @Override
        public void updateBulkheadWaitingDuration(long time) {
        }

        @Override
        public void rateLimitDecisionMade(boolean permitted) {
        }
    }
}
