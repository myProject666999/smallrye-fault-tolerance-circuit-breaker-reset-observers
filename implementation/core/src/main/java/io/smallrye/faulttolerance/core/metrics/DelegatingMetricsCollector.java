package io.smallrye.faulttolerance.core.metrics;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import io.smallrye.faulttolerance.core.FaultToleranceContext;
import io.smallrye.faulttolerance.core.FaultToleranceStrategy;
import io.smallrye.faulttolerance.core.Future;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;

public class DelegatingMetricsCollector<V> implements FaultToleranceStrategy<V> {
    private final FaultToleranceStrategy<V> delegate;
    private final MetricsProvider provider;
    private final MeteredOperation originalOperation;
    private final CircuitBreaker<?> circuitBreaker; // null if the guarded operation doesn't have one

    // keyed by `MeteredOperation.cacheKey()`
    private final ConcurrentMap<Object, MetricsCollector<V>> cache = new ConcurrentHashMap<>();

    public DelegatingMetricsCollector(FaultToleranceStrategy<V> delegate,
            MetricsProvider provider, MeteredOperation originalOperation) {
        this(delegate, provider, originalOperation, null);
    }

    public DelegatingMetricsCollector(FaultToleranceStrategy<V> delegate,
            MetricsProvider provider, MeteredOperation originalOperation, CircuitBreaker<?> circuitBreaker) {
        this.delegate = delegate;
        this.provider = provider;
        this.originalOperation = originalOperation;
        this.circuitBreaker = circuitBreaker;
    }

    @Override
    public Future<V> apply(FaultToleranceContext<V> ctx) {
        MeteredOperationMetadata metadata = ctx.get(MeteredOperationMetadata.class);
        MeteredOperation operation = metadata != null
                ? new DelegatingMeteredOperation(originalOperation, metadata)
                : originalOperation;
        FaultToleranceStrategy<V> delegate;
        if (operation.enabled()) {
            delegate = cache.computeIfAbsent(operation.cacheKey(),
                    ignored -> {
                        MetricsCollector<V> collector = new MetricsCollector<>(this.delegate, provider.create(operation),
                                operation);
                        if (circuitBreaker != null) {
                            // all metrics collectors created here share the same circuit breaker,
                            // so they all observe it and report a consistent current state
                            // (time in each state is accounted from the moment of creation
                            // of each collector)
                            collector.observeCircuitBreaker(circuitBreaker);
                        }
                        return collector;
                    });
        } else {
            delegate = this.delegate;
        }
        return delegate.apply(ctx);
    }
}
