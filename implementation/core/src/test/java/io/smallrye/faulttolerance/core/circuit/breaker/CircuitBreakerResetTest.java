package io.smallrye.faulttolerance.core.circuit.breaker;

import static io.smallrye.faulttolerance.core.FaultToleranceContextUtil.sync;
import static io.smallrye.faulttolerance.core.Invocation.invocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.smallrye.faulttolerance.core.stopwatch.TestStopwatch;
import io.smallrye.faulttolerance.core.timer.TestTimer;
import io.smallrye.faulttolerance.core.util.SetBasedExceptionDecision;
import io.smallrye.faulttolerance.core.util.SetOfThrowables;
import io.smallrye.faulttolerance.core.util.TestException;

public class CircuitBreakerResetTest {
    private static final SetOfThrowables testException = SetOfThrowables.create(TestException.class);

    private TestStopwatch stopwatch;
    private TestTimer timer;

    @BeforeEach
    public void setUp() {
        stopwatch = new TestStopwatch();
        timer = new TestTimer();
    }

    private CircuitBreaker<String> newCircuitBreaker() {
        return new CircuitBreaker<>(invocation(), "test invocation",
                new SetBasedExceptionDecision(testException, SetOfThrowables.EMPTY, false),
                1000, 1, 1.0, 1, stopwatch, timer);
    }

    private void openCircuitBreaker(CircuitBreaker<String> cb) {
        assertThatThrownBy(cb.apply(sync(TestException::doThrow))::awaitBlocking)
                .isExactlyInstanceOf(TestException.class);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
    }

    @Test
    public void resetInOpenStateNotifiesObservers() {
        CircuitBreaker<String> cb = newCircuitBreaker();
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(events::add);

        openCircuitBreaker(cb);
        assertThat(events).containsExactly(CircuitBreakerEvents.StateTransition.TO_OPEN);

        cb.reset();
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);
    }

    @Test
    public void resetInHalfOpenStateNotifiesObservers() {
        CircuitBreaker<String> cb = newCircuitBreaker();
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(events::add);

        openCircuitBreaker(cb);
        timer.executeSynchronously(timer.nextScheduledTask());
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_HALF_OPEN);
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_HALF_OPEN);

        cb.reset();
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_HALF_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);
    }

    @Test
    public void repeatedResetInClosedStateDoesNotNotify() {
        CircuitBreaker<String> cb = newCircuitBreaker();
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(events::add);

        cb.reset();
        cb.reset();
        assertThat(events).isEmpty();

        openCircuitBreaker(cb);
        cb.reset();
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);

        cb.reset();
        cb.reset();
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);
    }

    @Test
    public void leftoverTimerTaskAfterResetDoesNotNotify() {
        CircuitBreaker<String> cb = newCircuitBreaker();
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(events::add);

        openCircuitBreaker(cb);
        cb.reset();

        // the timer task scheduled when the circuit breaker moved to open is not cancelled
        // by `reset`; when it runs, its CAS fails and no event may be fired
        timer.executeSynchronously(timer.nextScheduledTask());

        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);
    }

    @Test
    public void observerExceptionsAreSwallowed() {
        CircuitBreaker<String> cb = newCircuitBreaker();
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(ignored -> {
            throw new RuntimeException("test");
        });
        cb.registerStateObserver(events::add);

        openCircuitBreaker(cb);
        assertThatCode(cb::reset).doesNotThrowAnyException();
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED);
    }

    @Test
    public void resetRacingWithInvocationTransition() throws Exception {
        CircuitBreaker<String> cb = newCircuitBreaker();

        CountDownLatch observerEntered = new CountDownLatch(1);
        CountDownLatch observerMayLeave = new CountDownLatch(1);
        List<CircuitBreakerEvents.StateTransition> events = new CopyOnWriteArrayList<>();
        cb.registerStateObserver(event -> {
            if (event == CircuitBreakerEvents.StateTransition.TO_CLOSED) {
                observerEntered.countDown();
                try {
                    observerMayLeave.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        cb.registerStateObserver(events::add);

        openCircuitBreaker(cb);

        AtomicReference<Throwable> resetError = new AtomicReference<>();
        Thread resetThread = new Thread(() -> {
            try {
                cb.reset();
            } catch (Throwable t) {
                resetError.set(t);
            }
        });
        resetThread.start();

        // the reset thread is now blocked inside the observer notification,
        // holding the circuit breaker's state change lock
        assertThat(observerEntered.await(10, TimeUnit.SECONDS)).isTrue();

        AtomicReference<Throwable> invocationError = new AtomicReference<>();
        Thread invocationThread = new Thread(() -> {
            try {
                cb.apply(sync(TestException::doThrow)).awaitBlocking();
            } catch (Throwable t) {
                invocationError.set(t);
            }
        });
        invocationThread.start();

        // give the invocation thread a chance to move the circuit breaker to open;
        // its notification is serialized behind the reset notification
        Thread.sleep(500);
        assertThat(invocationThread.isAlive()).isTrue();

        observerMayLeave.countDown();
        resetThread.join(10_000);
        invocationThread.join(10_000);

        assertThat(resetThread.isAlive()).isFalse();
        assertThat(invocationThread.isAlive()).isFalse();
        assertThat(resetError.get()).isNull();
        assertThat(invocationError.get()).isExactlyInstanceOf(TestException.class);

        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(events).containsExactly(
                CircuitBreakerEvents.StateTransition.TO_OPEN,
                CircuitBreakerEvents.StateTransition.TO_CLOSED,
                CircuitBreakerEvents.StateTransition.TO_OPEN);
    }
}
