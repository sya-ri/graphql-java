package graphql.execution.incremental;

import com.google.common.collect.ImmutableList;
import graphql.Internal;
import graphql.execution.AbortExecutionException;
import graphql.execution.reactive.SingleSubscriberPublisher;
import graphql.incremental.DelayedIncrementalPartialResult;
import graphql.incremental.IncrementalPayload;
import graphql.util.LockKit;
import graphql.util.Pair;
import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;

import static graphql.Assert.assertNotNull;
import static graphql.incremental.DelayedIncrementalPartialResultImpl.newIncrementalExecutionResult;
import static graphql.util.Pair.pair;

/**
 * This provides support for @defer directives on fields that mean that results will be sent AFTER
 * the main result is sent via a Publisher stream.
 */
@Internal
public class IncrementalCallState {
    // A future registered by an earlier drain can complete inline during a later one.
    // Keep outer drains visible when one execution resumes another on the same thread.
    private static final ThreadLocal<Deque<IncrementalCallState>> ACTIVE_DRAINS = ThreadLocal.withInitial(ArrayDeque::new);

    private volatile boolean subscribed;
    private volatile boolean incrementalCallsDetected;
    private final Deque<IncrementalCall<? extends IncrementalPayload>> incrementalCalls = new ConcurrentLinkedDeque<>();
    private int pendingCalls;
    private final LockKit.ReentrantLock publisherLock = new LockKit.ReentrantLock();
    private final Set<AlternativeCallContext> activeParents = new LinkedHashSet<>();
    private final Map<IncrementalCall<? extends IncrementalPayload>, AlternativeCallContext> callParents = new LinkedHashMap<>();
    private final Map<AlternativeCallContext, List<Pair<@Nullable AlternativeCallContext, IncrementalPayload>>> readyChildrenByParent = new LinkedHashMap<>();

    private volatile @Nullable SingleSubscriberPublisher<DelayedIncrementalPartialResult> publisher;
    // A completed list item can precede both later calls and the parent data in the initial result.
    private @Nullable Deque<IncrementalPayload> readyToPublish;
    private @Nullable Throwable terminalFailure;
    private volatile boolean stopped;

    @SuppressWarnings("FutureReturnValueIgnored")
    private void invoke(IncrementalCall<? extends IncrementalPayload> currentCall, boolean eager) {
        AlternativeCallContext parentContext = publisherLock.callLocked(() -> callParents.remove(currentCall));
        if (stopped) {
            return;
        }
        CompletableFuture<? extends IncrementalPayload> future;
        try {
            future = currentCall.invoke();
        } catch (Throwable failure) {
            if (!eager && subscribed) {
                onCallFailed(failure);
                return;
            }
            throw failure;
        }
        future.whenComplete((payload, exception) -> {
            if (exception != null) {
                onCallFailed(exception);
                return;
            }

            // A subscriber can wait on another completion. Never call it while holding the state lock.
            Runnable notification = publisherLock.callLocked(() -> onCallCompleted(currentCall, payload, parentContext));
            while (notification != null) {
                notification.run();
                notification = publisherLock.callLocked(this::nextNotification);
            }
            resumeDraining();
        });
    }

    private void resumeDraining() {
        if (subscribed && !incrementalCalls.isEmpty() && !ACTIVE_DRAINS.get().contains(this)) {
            startDrainingNow();
        }
    }

    private void onCallFailed(Throwable exception) {
        boolean publishError = publisherLock.callLocked(() -> recordFailure(exception));
        if (publishError) {
            assertNotNull(publisher).offerError(exception);
        }
    }

    private boolean recordFailure(Throwable exception) {
        if (stopped) {
            return false;
        }
        terminalFailure = exception;
        if (publisher == null) {
            return false;
        }
        // Deliver an error after any successful results already waiting on the subscriber.
        stopPendingCalls();
        return readyToPublish == null;
    }

    private @Nullable Runnable onCallCompleted(
            IncrementalCall<? extends IncrementalPayload> completedCall,
            IncrementalPayload payload,
            @Nullable AlternativeCallContext parentContext
    ) {
        if (stopped) {
            return null;
        }
        AlternativeCallContext context = completedCall instanceof DeferredFragmentCall deferred
                ? deferred.getAlternativeCallContext() : null;
        if (parentContext != null && activeParents.contains(parentContext)) {
            readyChildrenByParent.computeIfAbsent(parentContext, key -> new ArrayList<>()).add(pair(context, payload));
            return null;
        }

        // Before the initial result all payloads wait. Afterwards only the first producer
        // drains the queue, so concurrent completions cannot overtake each other.
        boolean publish = publisher != null && readyToPublish == null;
        if (readyToPublish == null) {
            readyToPublish = new ArrayDeque<>();
        }
        Deque<AlternativeCallContext> toRelease = new ArrayDeque<>(1);
        queueResult(context, payload, toRelease);
        while (!toRelease.isEmpty()) {
            AlternativeCallContext parent = toRelease.remove();
            activeParents.remove(parent);
            List<Pair<@Nullable AlternativeCallContext, IncrementalPayload>> children = readyChildrenByParent.remove(parent);
            if (children != null) {
                children.forEach(child -> queueResult(child.first, child.second, toRelease));
            }
        }
        return publish ? nextNotification() : null;
    }

    private @Nullable Runnable nextNotification() {
        if (readyToPublish == null) {
            return null;
        }
        SingleSubscriberPublisher<DelayedIncrementalPartialResult> target = assertNotNull(publisher);
        IncrementalPayload payload = readyToPublish.poll();
        if (payload == null) {
            readyToPublish = null;
            Throwable failure = terminalFailure;
            return failure == null ? null : () -> target.offerError(failure);
        }
        DelayedIncrementalPartialResult result = completePendingCall(payload);
        return () -> {
            target.offer(result);
            if (!result.hasNext()) {
                target.noMoreData();
            }
        };
    }

    private DelayedIncrementalPartialResult completePendingCall(IncrementalPayload payload) {
        pendingCalls--;
        return newIncrementalExecutionResult()
                .incrementalItems(Collections.singletonList(payload))
                .hasNext(pendingCalls != 0)
                .build();
    }

    private void queueResult(
            @Nullable AlternativeCallContext context,
            IncrementalPayload payload,
            Deque<AlternativeCallContext> toRelease
    ) {
        assertNotNull(readyToPublish).add(payload);
        if (context == null) {
            return;
        }
        toRelease.add(context);
    }

    public void enqueue(IncrementalCall<? extends IncrementalPayload> incrementalCall) {
        enqueue(incrementalCall, null);
    }

    public void enqueue(
            IncrementalCall<? extends IncrementalPayload> incrementalCall,
            @Nullable AlternativeCallContext parentContext
    ) {
        publisherLock.runLocked(() -> {
            if (stopped) {
                return;
            }
            if (incrementalCall instanceof DeferredFragmentCall) {
                activeParents.add(((DeferredFragmentCall) incrementalCall).getAlternativeCallContext());
            }
            if (parentContext != null && activeParents.contains(parentContext)) {
                callParents.put(incrementalCall, parentContext);
            }
            incrementalCallsDetected = true;
            incrementalCalls.offer(incrementalCall);
            pendingCalls++;
        });
    }

    public void enqueue(Collection<IncrementalCall<? extends IncrementalPayload>> calls) {
        enqueue(calls, null);
    }

    public void enqueue(
            Collection<IncrementalCall<? extends IncrementalPayload>> calls,
            @Nullable AlternativeCallContext parentContext
    ) {
        calls.forEach(call -> enqueue(call, parentContext));
    }

    public void schedule(
            Collection<IncrementalCall<? extends IncrementalPayload>> calls,
            @Nullable AlternativeCallContext parentContext,
            boolean eager
    ) {
        if (eager) {
            // Keep the next eager call at the tail so removing it does not scan its siblings.
            enqueue(calls.size() > 1 ? ImmutableList.copyOf(calls).reverse() : calls, parentContext);
            drainIncrementalCalls(calls);
        } else {
            enqueue(calls, parentContext);
        }
        // A subscribed parent may have completed while its children were being scheduled.
        resumeDraining();
    }

    public boolean getIncrementalCallsDetected() {
        return incrementalCallsDetected;
    }

    public Publisher<DelayedIncrementalPartialResult> startDeferredCalls() {
        return publisherLock.callLocked(this::startPublisher);
    }

    private SingleSubscriberPublisher<DelayedIncrementalPartialResult> startPublisher() {
        if (publisher != null) {
            return publisher;
        }
        Collection<IncrementalPayload> completed = readyToPublish == null ? Collections.emptyList() : readyToPublish;
        readyToPublish = null;
        if (terminalFailure != null) {
            stopPendingCalls();
            publisher = new SingleSubscriberPublisher<>();
            publisher.offerError(terminalFailure);
            return publisher;
        }
        publisher = new SingleSubscriberPublisher<>(() -> {
            subscribed = true;
            startDrainingNow();
        });
        publishCompleted(publisher, completed);
        return publisher;
    }

    private void publishCompleted(SingleSubscriberPublisher<DelayedIncrementalPartialResult> target, Collection<IncrementalPayload> completed) {
        for (IncrementalPayload payload : completed) {
            target.offer(completePendingCall(payload));
        }
        if (!completed.isEmpty() && pendingCalls == 0) {
            target.noMoreData();
        }
    }

    private void stopPendingCalls() {
        stopped = true;
        incrementalCalls.clear();
        activeParents.clear();
        callParents.clear();
        readyChildrenByParent.clear();
    }

    public void startDrainingNow() {
        drainIncrementalCalls(null);
    }

    private void drainIncrementalCalls(@Nullable Collection<IncrementalCall<? extends IncrementalPayload>> calls) {
        Deque<IncrementalCallState> drains = ACTIVE_DRAINS.get();
        drains.push(this);
        try {
            invokeQueuedCalls(calls);
        } catch (AbortExecutionException e) {
            if (calls == null) {
                throw e;
            }
            onCallFailed(e);
            throw e;
        } finally {
            drains.pop();
            if (drains.isEmpty()) {
                ACTIVE_DRAINS.remove();
            }
        }
    }

    private void invokeQueuedCalls(@Nullable Collection<IncrementalCall<? extends IncrementalPayload>> calls) {
        if (calls == null) {
            IncrementalCall<? extends IncrementalPayload> call;
            while (!stopped && (call = incrementalCalls.poll()) != null) {
                invoke(call, false);
            }
            return;
        }

        // A nested eager start must not recursively invoke its parent's siblings.
        for (IncrementalCall<? extends IncrementalPayload> call : calls) {
            if (incrementalCalls.removeLastOccurrence(call)) {
                invoke(call, true);
            }
        }
    }

}
