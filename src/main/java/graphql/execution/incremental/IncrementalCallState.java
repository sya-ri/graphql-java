package graphql.execution.incremental;

import com.google.common.collect.ImmutableList;
import graphql.Internal;
import graphql.execution.AbortExecutionException;
import graphql.execution.ResultPath;
import graphql.execution.reactive.SingleSubscriberPublisher;
import graphql.incremental.DeferPayload;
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
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedDeque;

import static graphql.Assert.assertNotNull;
import static graphql.collect.ImmutableKit.addToList;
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
    private final Map<AlternativeCallContext, List<IncrementalCall<? extends IncrementalPayload>>> childrenByParent = new LinkedHashMap<>();
    private final Map<IncrementalCall<? extends IncrementalPayload>, AlternativeCallContext> callParents = new LinkedHashMap<>();
    private final Map<AlternativeCallContext, List<Pair<@Nullable AlternativeCallContext, IncrementalPayload>>> readyChildrenByParent = new LinkedHashMap<>();

    private boolean publisherRequested;
    private volatile @Nullable SingleSubscriberPublisher<DelayedIncrementalPartialResult> publisher;
    // A completed list item can precede both later calls and the parent data in the initial result.
    private @Nullable Deque<IncrementalPayload> readyToPublish;
    private volatile @Nullable CompletableFuture<Void> cancellationFuture;
    private Map<List<Object>, List<ResultPath>> incompleteObjects = Collections.emptyMap();
    private Map<IncrementalPayload, AlternativeCallContext> sharedResults = Collections.emptyMap();
    private @Nullable Throwable failureBeforeCancellation;
    private @Nullable Throwable terminalFailure;
    private volatile boolean stopped;

    @SuppressWarnings("FutureReturnValueIgnored")
    private void invoke(IncrementalCall<? extends IncrementalPayload> currentCall, boolean eager) {
        AlternativeCallContext parentContext = publisherLock.callLocked(() -> callParents.remove(currentCall));
        if (shouldSkip(parentContext)) {
            return;
        }
        CompletableFuture<? extends IncrementalPayload> future;
        try {
            future = currentCall.invoke();
        } catch (Throwable failure) {
            if (!eager && subscribed) {
                onCallFailed(failure, parentContext);
                return;
            }
            if (publisherLock.callLocked(() -> shouldSkip(parentContext))) {
                return;
            }
            throw failure;
        }
        future.whenComplete((payload, exception) -> {
            if (exception != null) {
                onCallFailed(exception, parentContext);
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

    private boolean shouldSkip(@Nullable AlternativeCallContext parent) {
        return stopped || parent != null && parent.isDiscarded();
    }

    private void onCallFailed(Throwable exception, @Nullable AlternativeCallContext parentContext) {
        Throwable cause = exception instanceof CompletionException && cancellationFuture != null ? exception.getCause() : exception;
        boolean publishError = publisherLock.callLocked(() -> recordFailure(exception, cause instanceof AbortExecutionException, parentContext));
        if (publishError) {
            assertNotNull(publisher).offerError(exception);
        }
    }

    private boolean recordFailure(Throwable exception, boolean aborted, @Nullable AlternativeCallContext parentContext) {
        if (shouldSkip(parentContext)) {
            return false;
        }
        terminalFailure = exception;
        if (publisher == null) {
            if (cancellationFuture != null && !(aborted && isCancellingInitialResult())) {
                failureBeforeCancellation = exception;
            }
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
        if (shouldSkip(parentContext)) {
            return null;
        }
        AlternativeCallContext context = completedCall instanceof DeferredFragmentCall deferred
                ? deferred.getAlternativeCallContext() : null;
        if (context != null && ((DeferPayload) payload).getData() == null) {
            discardChildren(context);
        }
        if (parentContext != null && parentContext.isPending()) {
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
            parent.release();
            childrenByParent.remove(parent);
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

    private void discardChildren(AlternativeCallContext parent) {
        // Account for all descendants before computing hasNext, including calls still in flight.
        Deque<AlternativeCallContext> toDiscard = new ArrayDeque<>();
        toDiscard.add(parent);
        for (AlternativeCallContext field : parent.getSharedFields()) {
            boolean lastParent = field.removeParent();
            if (lastParent) {
                toDiscard.add(field);
            }
        }
        while (!toDiscard.isEmpty()) {
            discardChildren(toDiscard.remove(), toDiscard);
        }
    }

    private void discardChildren(AlternativeCallContext context, Deque<AlternativeCallContext> toDiscard) {
        context.discard();
        readyChildrenByParent.remove(context);
        List<IncrementalCall<? extends IncrementalPayload>> children = childrenByParent.remove(context);
        if (children == null) {
            return;
        }
        pendingCalls -= children.size();
        for (IncrementalCall<? extends IncrementalPayload> child : children) {
            if (child instanceof DeferredFragmentCall deferred) {
                // All fragments sharing a nested field lost the same ancestor, including those not yet enqueued.
                AlternativeCallContext childContext = deferred.getAlternativeCallContext();
                toDiscard.add(childContext);
                toDiscard.addAll(childContext.getSharedFields());
            }
        }
    }

    private void queueResult(
            @Nullable AlternativeCallContext context,
            IncrementalPayload payload,
            Deque<AlternativeCallContext> toRelease
    ) {
        assertNotNull(readyToPublish).add(payload);
        if (context == null || context.isDiscarded()) {
            return;
        }
        toRelease.add(context);
        boolean hasSharedErrors = false;
        for (AlternativeCallContext field : context.getSharedFields()) {
            toRelease.add(field);
            if (cancellationFuture != null && !field.getErrors().isEmpty()) {
                hasSharedErrors = true;
            }
        }
        if (hasSharedErrors) {
            if (sharedResults.isEmpty()) {
                sharedResults = new IdentityHashMap<>();
            }
            sharedResults.put(payload, context);
        }
    }

    public void enqueue(IncrementalCall<? extends IncrementalPayload> incrementalCall) {
        enqueue(incrementalCall, null);
    }

    public void enqueue(
            IncrementalCall<? extends IncrementalPayload> incrementalCall,
            @Nullable AlternativeCallContext parentContext
    ) {
        AlternativeCallContext parent = parentContext != null && incrementalCall instanceof DeferredFragmentCall deferred
                ? parentContext.getDeliveryParent(deferred.getPath()) : parentContext;
        publisherLock.runLocked(() -> {
            if (shouldSkip(parent)) {
                return;
            }
            if (incrementalCall instanceof DeferredFragmentCall deferred) {
                deferred.getAlternativeCallContext().registerParent();
            }
            if (parent != null && parent.isPending()) {
                callParents.put(incrementalCall, parent);
                childrenByParent.computeIfAbsent(parent, key -> new ArrayList<>()).add(incrementalCall);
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

    public void enablePartialResults(CompletableFuture<Void> cancellationFuture) {
        this.cancellationFuture = cancellationFuture;
    }

    public boolean isCancellingInitialResult() {
        CompletableFuture<Void> cancellation = cancellationFuture;
        return cancellation != null && cancellation.isDone();
    }

    public void markIncomplete(AlternativeCallContext call, ResultPath path) {
        publisherLock.runLocked(() -> {
            if (stopped || !isCancellingInitialResult()) {
                return;
            }
            if (incompleteObjects.isEmpty()) {
                incompleteObjects = new LinkedHashMap<>();
            }
            List<Object> field = call.getFieldPath(path).toList();
            incompleteObjects.computeIfAbsent(field, key -> new ArrayList<>()).add(path);
        });
    }

    // The execution strategy still checks cancellation unless partial capture has already
    // committed a successful result. A later completion hook must not change that decision.
    public boolean onInitialResult() {
        if (cancellationFuture == null) {
            return true;
        }
        return publisherLock.callLocked(() -> {
            if (isCancellingInitialResult()) {
                // Keep the cancellation visible to eager calls while the initial response is built.
                stopPendingCalls();
                terminalFailure = failureBeforeCancellation;
            } else {
                cancellationFuture = null;
            }
            return stopped;
        });
    }

    public Publisher<DelayedIncrementalPartialResult> startDeferredCalls() {
        return assertNotNull(startDeferredCalls(null));
    }

    public @Nullable Publisher<DelayedIncrementalPartialResult> startDeferredCalls(@Nullable Object initialData) {
        Collection<IncrementalPayload> snapshot = publisherLock.callLocked(this::startPublisher);
        if (snapshot == null) {
            return publisher;
        }

        // Cancellation stopped further publication. Inspect user-provided response maps outside the lock.
        try {
            snapshot = filterCancelledResults(initialData, snapshot);
            if (snapshot.isEmpty()) {
                return null;
            }
            pendingCalls = snapshot.size();
            SingleSubscriberPublisher<DelayedIncrementalPartialResult> target = new SingleSubscriberPublisher<>();
            publishCompleted(target, snapshot);
            publisher = target;
            return target;
        } finally {
            incompleteObjects = Collections.emptyMap();
            sharedResults = Collections.emptyMap();
        }
    }

    // Only partial cancellation needs the initial data to decide which payloads can be sent.
    private @Nullable Collection<IncrementalPayload> startPublisher() {
        // A cancelled request may have no surviving payloads and therefore no publisher.
        if (publisherRequested) {
            return null;
        }
        publisherRequested = true;
        cancellationFuture = null;
        Collection<IncrementalPayload> completed = readyToPublish == null ? Collections.emptyList() : readyToPublish;
        readyToPublish = null;
        if (stopped && terminalFailure == null) {
            return completed;
        }
        sharedResults = Collections.emptyMap();
        if (terminalFailure != null) {
            stopPendingCalls();
            incompleteObjects = Collections.emptyMap();
            publisher = new SingleSubscriberPublisher<>();
            publisher.offerError(terminalFailure);
            return null;
        }
        publisher = new SingleSubscriberPublisher<>(() -> {
            subscribed = true;
            startDrainingNow();
        });
        publishCompleted(publisher, completed);
        return null;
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
        childrenByParent.clear();
        callParents.clear();
        readyChildrenByParent.clear();
    }

    private Collection<IncrementalPayload> filterCancelledResults(@Nullable Object initialData, Collection<IncrementalPayload> completed) {
        if (initialData == null) {
            return Collections.emptyList();
        }
        List<IncrementalPayload> retained = new ArrayList<>(completed.size());
        Map<List<Object>, Object> parents = new LinkedHashMap<>();
        Map<AlternativeCallContext, AlternativeCallContext> recipients = new LinkedHashMap<>();
        for (IncrementalPayload payload : completed) {
            List<Object> path = payload.getPath();
            if (!hasValueAtPath(initialData, path, 0, parents)) {
                continue;
            }
            Map<?, ?> fields = payload instanceof DeferPayload defer && defer.getData() instanceof Map<?, ?> data ? data : Collections.emptyMap();
            if (!incompleteObjects.isEmpty() && hasIncompleteObject(path, fields)) {
                continue;
            }
            retained.add(payload);
            registerParents(path, fields, parents);
            AlternativeCallContext fragment = sharedResults.get(payload);
            if (fragment != null) {
                fragment.registerErrorRecipients(recipients);
            }
        }
        if (!recipients.isEmpty()) {
            retained.replaceAll(payload -> {
                AlternativeCallContext fragment = sharedResults.get(payload);
                return fragment == null ? payload : fragment.restoreSharedErrors((DeferPayload) payload, recipients);
            });
        }
        return retained;
    }

    // A nested defer can target an object or list introduced by an earlier patch.
    private void registerParents(List<Object> path, Map<?, ?> fields, Map<List<Object>, Object> parents) {
        fields.forEach((field, value) -> {
            if (value instanceof Map<?, ?> || value instanceof List<?>) {
                parents.put(addToList(path, field), value);
            }
        });
    }

    private boolean hasIncompleteObject(List<Object> path, Map<?, ?> fields) {
        // A dropped fetch matters only if its object survived non-null propagation.
        for (Object field : fields.keySet()) {
            List<ResultPath> missing = incompleteObjects.get(addToList(path, field));
            if (missing != null && missing.stream().anyMatch(missingPath -> hasValueAtPath(fields, missingPath.toList(), path.size(), Collections.emptyMap()))) {
                return true;
            }
        }
        return false;
    }

    private boolean hasValueAtPath(@Nullable Object data, List<Object> path, int start, Map<List<Object>, Object> parents) {
        for (int i = start; i < path.size(); i++) {
            Object segment = path.get(i);
            if (data instanceof Map<?, ?> fields) {
                data = fields.containsKey(segment) ? fields.get(segment) : parents.get(path.subList(0, i + 1));
            } else if (segment instanceof Integer index && data instanceof List<?> list && index >= 0 && index < list.size()) {
                data = list.get(index);
            } else {
                return false;
            }
        }
        return data != null;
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
            onCallFailed(e, null);
            // Let the execution strategy return the fields it already has on cancellation.
            if (!isCancellingInitialResult()) {
                throw e;
            }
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
