package io.smallrye.faulttolerance.core.metrics;

import static io.smallrye.faulttolerance.core.metrics.MetricsLogger.LOG;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import io.smallrye.faulttolerance.api.CircuitBreakerState;
import io.smallrye.faulttolerance.core.Completer;
import io.smallrye.faulttolerance.core.FaultToleranceContext;
import io.smallrye.faulttolerance.core.FaultToleranceStrategy;
import io.smallrye.faulttolerance.core.Future;
import io.smallrye.faulttolerance.core.bulkhead.BulkheadEvents;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreakerEvents;
import io.smallrye.faulttolerance.core.fallback.FallbackEvents;
import io.smallrye.faulttolerance.core.rate.limit.RateLimitEvents;
import io.smallrye.faulttolerance.core.retry.RetryEvents;
import io.smallrye.faulttolerance.core.timeout.TimeoutEvents;
import io.smallrye.faulttolerance.core.util.TimeSource;

public class MetricsCollector<V> implements FaultToleranceStrategy<V> {
    private final FaultToleranceStrategy<V> delegate;
    private final MetricsRecorder metrics;
    private final TimeSource timeSource;
    private final boolean mayBeAsync;
    private final boolean hasBulkhead;
    private final boolean hasCircuitBreaker;
    private final boolean hasRateLimit;
    private final boolean hasRetry;
    private final boolean hasTimeout;

    // per-invocation metric values are stored in local variables in the `registerMetrics` method
    // shared metric values (for stateful fault tolerance strategies) are stored in fields below

    // circuit breaker

    private volatile CircuitBreakerTimes cbTimes;

    // bulkhead

    private final AtomicLong runningExecutions = new AtomicLong();
    private final AtomicLong waitingExecutions = new AtomicLong();

    public MetricsCollector(FaultToleranceStrategy<V> delegate, MetricsRecorder metrics, MeteredOperation operation) {
        this(delegate, metrics, operation, TimeSource.system());
    }

    public MetricsCollector(FaultToleranceStrategy<V> delegate, MetricsRecorder metrics, MeteredOperation operation,
            TimeSource timeSource) {
        this.delegate = delegate;
        this.metrics = metrics;
        this.timeSource = timeSource;
        this.mayBeAsync = operation.mayBeAsynchronous();
        this.hasBulkhead = operation.hasBulkhead();
        this.hasCircuitBreaker = operation.hasCircuitBreaker();
        this.hasRateLimit = operation.hasRateLimit();
        this.hasRetry = operation.hasRetry();
        this.hasTimeout = operation.hasTimeout();

        this.cbTimes = new CircuitBreakerTimes(CircuitBreakerState.CLOSED,
                timeSource.nanoTime(), 0, 0, 0);

        if (hasCircuitBreaker) {
            metrics.registerCircuitBreakerIsClosed(() -> cbTimes.currentState == CircuitBreakerState.CLOSED);
            metrics.registerCircuitBreakerIsOpen(() -> cbTimes.currentState == CircuitBreakerState.OPEN);
            metrics.registerCircuitBreakerIsHalfOpen(() -> cbTimes.currentState == CircuitBreakerState.HALF_OPEN);

            metrics.registerCircuitBreakerTimeSpentInClosed(
                    () -> cbTimes.timeInState(CircuitBreakerState.CLOSED, timeSource.nanoTime()));
            metrics.registerCircuitBreakerTimeSpentInOpen(
                    () -> cbTimes.timeInState(CircuitBreakerState.OPEN, timeSource.nanoTime()));
            metrics.registerCircuitBreakerTimeSpentInHalfOpen(
                    () -> cbTimes.timeInState(CircuitBreakerState.HALF_OPEN, timeSource.nanoTime()));
        }

        if (hasBulkhead) {
            metrics.registerBulkheadExecutionsRunning(runningExecutions::get);
            if (mayBeAsync) {
                metrics.registerBulkheadExecutionsWaiting(waitingExecutions::get);
            }
        }
    }

    /**
     * Registers this metrics collector as a state observer of given circuit breaker and adopts
     * the circuit breaker's current state as the initial state. This is how the collector learns
     * about all state transitions, including those caused by {@code CircuitBreakerMaintenance.reset()}
     * outside of any guarded invocation. Must be called at most once, before the first invocation
     * (or, at the latest, during the first invocation, when the collector is created lazily).
     */
    public void observeCircuitBreaker(CircuitBreaker<?> circuitBreaker) {
        if (!hasCircuitBreaker) {
            return;
        }

        circuitBreaker.registerStateObserver(this::circuitBreakerStateTransition);

        // the circuit breaker may have transitioned to a different state before this collector
        // was created (and registered as an observer above); time in each state is accounted
        // from this moment on
        CircuitBreakerState initialState = switch (circuitBreaker.currentState()) {
            case CircuitBreaker.STATE_CLOSED -> CircuitBreakerState.CLOSED;
            case CircuitBreaker.STATE_OPEN -> CircuitBreakerState.OPEN;
            case CircuitBreaker.STATE_HALF_OPEN -> CircuitBreakerState.HALF_OPEN;
            default -> throw new IllegalStateException("Unknown circuit breaker state " + circuitBreaker.currentState());
        };
        cbTimes = new CircuitBreakerTimes(initialState, timeSource.nanoTime(), 0, 0, 0);
    }

    // called by the circuit breaker, serialized with all other state transition notifications
    private void circuitBreakerStateTransition(CircuitBreakerEvents.StateTransition event) {
        CircuitBreakerTimes current = cbTimes;
        long now = timeSource.nanoTime();
        long elapsed = now - current.currentStateStart;
        // the elapsed time is accounted to the _actual_ previous state, not to a state
        // inferred from the transition target
        cbTimes = switch (current.currentState) {
            case CLOSED -> new CircuitBreakerTimes(event.targetState,
                    now, current.closedTime + elapsed, current.openTime, current.halfOpenTime);
            case OPEN -> new CircuitBreakerTimes(event.targetState,
                    now, current.closedTime, current.openTime + elapsed, current.halfOpenTime);
            case HALF_OPEN -> new CircuitBreakerTimes(event.targetState,
                    now, current.closedTime, current.openTime, current.halfOpenTime + elapsed);
        };

        if (event.targetState == CircuitBreakerState.OPEN) {
            metrics.circuitBreakerMovedToOpen();
        }
    }

    @Override
    public Future<V> apply(FaultToleranceContext<V> ctx) {
        LOG.trace("MetricsCollector started");
        try {
            registerMetrics(ctx);

            Completer<V> result = Completer.create();

            Future<V> originalResult;
            try {
                originalResult = delegate.apply(ctx);
            } catch (Exception e) {
                originalResult = Future.ofError(e);
            }

            originalResult.then((value, error) -> {
                if (error == null) {
                    ctx.fireEvent(GeneralMetricsEvents.ExecutionFinished.VALUE_RETURNED);
                    result.complete(value);
                } else {
                    ctx.fireEvent(GeneralMetricsEvents.ExecutionFinished.EXCEPTION_THROWN);
                    result.completeWithError(error);
                }
            });

            return result.future();
        } finally {
            LOG.trace("MetricsCollector finished");
        }
    }

    private void registerMetrics(FaultToleranceContext<V> ctx) {
        long start = timeSource.nanoTime();

        // general + fallback

        AtomicBoolean fallbackDefined = new AtomicBoolean(false);
        AtomicBoolean fallbackApplied = new AtomicBoolean(false);
        ctx.registerEventHandler(FallbackEvents.Defined.class, ignored -> fallbackDefined.set(true));
        ctx.registerEventHandler(FallbackEvents.Applied.class, ignored -> fallbackApplied.set(true));

        ctx.registerEventHandler(GeneralMetricsEvents.ExecutionFinished.class,
                event -> metrics.executionFinished(event.succeeded, fallbackDefined.get(), fallbackApplied.get(),
                        timeSource.nanoTime() - start));

        // retry

        if (hasRetry) {
            AtomicBoolean retried = new AtomicBoolean(false);
            ctx.registerEventHandler(RetryEvents.Retried.class, ignored -> {
                metrics.retryAttempted();
                retried.set(true);
            });
            ctx.registerEventHandler(RetryEvents.Finished.class, event -> {
                if (RetryEvents.Result.VALUE_RETURNED == event.result) {
                    metrics.retryValueReturned(retried.get());
                } else if (RetryEvents.Result.EXCEPTION_NOT_RETRYABLE == event.result) {
                    metrics.retryExceptionNotRetryable(retried.get());
                } else if (RetryEvents.Result.MAX_RETRIES_REACHED == event.result) {
                    metrics.retryMaxRetriesReached(retried.get());
                } else if (RetryEvents.Result.MAX_DURATION_REACHED == event.result) {
                    metrics.retryMaxDurationReached(retried.get());
                }
            });
        }

        // timeout

        if (hasTimeout) {
            AtomicLong timeoutStart = new AtomicLong();
            ctx.registerEventHandler(TimeoutEvents.Started.class,
                    ignored -> timeoutStart.set(timeSource.nanoTime()));
            ctx.registerEventHandler(TimeoutEvents.Finished.class,
                    event -> metrics.timeoutFinished(event.timedOut, timeSource.nanoTime() - timeoutStart.get()));
        }

        // circuit breaker

        if (hasCircuitBreaker) {
            ctx.registerEventHandler(CircuitBreakerEvents.Finished.class,
                    event -> metrics.circuitBreakerFinished(event.result));
        }

        // bulkhead

        if (hasBulkhead) {
            AtomicLong runningStart = new AtomicLong();
            ctx.registerEventHandler(BulkheadEvents.DecisionMade.class, event -> metrics.bulkheadDecisionMade(event.accepted));
            ctx.registerEventHandler(BulkheadEvents.StartedRunning.class, ignored -> {
                runningExecutions.incrementAndGet();
                runningStart.set(timeSource.nanoTime());
            });
            ctx.registerEventHandler(BulkheadEvents.FinishedRunning.class, ignored -> {
                runningExecutions.decrementAndGet();
                metrics.updateBulkheadRunningDuration(timeSource.nanoTime() - runningStart.get());
            });

            if (mayBeAsync) {
                AtomicLong waitingStart = new AtomicLong();
                ctx.registerEventHandler(BulkheadEvents.StartedWaiting.class, ignored -> {
                    waitingExecutions.incrementAndGet();
                    waitingStart.set(timeSource.nanoTime());
                });
                ctx.registerEventHandler(BulkheadEvents.FinishedWaiting.class, ignored -> {
                    waitingExecutions.decrementAndGet();
                    metrics.updateBulkheadWaitingDuration(timeSource.nanoTime() - waitingStart.get());
                });
            }
        }

        // rate limit

        if (hasRateLimit) {
            ctx.registerEventHandler(RateLimitEvents.DecisionMade.class,
                    event -> metrics.rateLimitDecisionMade(event.permitted));
        }
    }

    private record CircuitBreakerTimes(CircuitBreakerState currentState,
            long currentStateStart,
            long closedTime,
            long openTime,
            long halfOpenTime) {
        long timeInState(CircuitBreakerState measuredState, long now) {
            long accumulated = switch (measuredState) {
                case CLOSED -> closedTime;
                case OPEN -> openTime;
                case HALF_OPEN -> halfOpenTime;
            };
            return currentState == measuredState
                    ? accumulated + (now - currentStateStart)
                    : accumulated;
        }
    }
}
