package graphql.execution.incremental


import graphql.ExecutionResultImpl
import graphql.execution.AbortExecutionException
import graphql.execution.ResultPath
import graphql.execution.pubsub.CapturingSubscriber
import graphql.incremental.DeferPayload
import graphql.incremental.DelayedIncrementalPartialResult
import io.reactivex.subscribers.TestSubscriber
import org.awaitility.Awaitility
import org.reactivestreams.Publisher
import spock.lang.Specification

import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.function.Supplier

class IncrementalCallStateDeferTest extends Specification {

    def "emits N deferred calls - ordering depends on call latency"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread("A", 100, "/field/path")) // <-- will finish last
        incrementalCallState.enqueue(offThread("B", 50, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread("C", 10, "/field/path")) // <-- will finish first

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(3, results)
        results[0].incremental[0].data["c"] == "C"
        results[1].incremental[0].data["b"] == "B"
        results[2].incremental[0].data["a"] == "A"
    }

    def "synchronous completions do not reenter a drain through another execution"() {
        given:
        def outer = new IncrementalCallState()
        def inner = new IncrementalCallState()
        def pending = new CompletableFuture<DeferPayload>()
        def payload = DeferPayload.newDeferredItem().build()
        def done = CompletableFuture.completedFuture(payload)
        def events = []
        inner.enqueue({
            pending.complete(payload)
            events << "inner"
            done
        } as IncrementalCall)
        outer.enqueue({ pending } as IncrementalCall)
        outer.enqueue({
            inner.startDrainingNow()
            events << "outer"
            done
        } as IncrementalCall)
        outer.enqueue({
            events << "sibling"
            done
        } as IncrementalCall)

        when:
        def results = startAndWaitCalls(outer)

        then:
        events == ["inner", "outer", "sibling"]
        assertResultsSizeAndHasNextRule(3, results)
    }

    def "scheduling more calls after subscription resumes the queue"() {
        given:
        def state = new IncrementalCallState()
        def parent = new CompletableFuture<DeferPayload>()
        def payload = DeferPayload.newDeferredItem().build()
        def done = CompletableFuture.completedFuture(payload)
        state.enqueue({ parent } as IncrementalCall)
        def subscriber = new TestSubscriber<DelayedIncrementalPartialResult>()
        state.startDeferredCalls().subscribe(subscriber)
        state.enqueue({ done } as IncrementalCall)
        def completesParent = {
            parent.complete(payload)
            done
        } as IncrementalCall

        when:
        state.schedule([completesParent], null, eager)

        then:
        subscriber.assertComplete().assertNoErrors()
        assertResultsSizeAndHasNextRule(3, subscriber.values())

        where:
        eager << [true, false]
    }

    def "a synchronous failure after a completed call is reported to the subscriber"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def payload = DeferPayload.newDeferredItem().build()
        incrementalCallState.enqueue({ CompletableFuture.completedFuture(payload) } as IncrementalCall)
        incrementalCallState.enqueue({ throw failure } as IncrementalCall)
        def subscriber = new TestSubscriber<DelayedIncrementalPartialResult>()

        when:
        incrementalCallState.startDeferredCalls().subscribe(subscriber)

        then:
        subscriber.assertSubscribed().assertError(failure).assertNotComplete()

        where:
        failure << [new IllegalStateException("Failed to start a deferred call"), new AssertionError("Unexpected result"), new AbortExecutionException("stop")]
    }

    def "a failure during onNext follows the results already waiting for delivery"() {
        given:
        def state = new IncrementalCallState()
        def first = new CompletableFuture<DeferPayload>()
        def second = new CompletableFuture<DeferPayload>()
        def third = new CompletableFuture<DeferPayload>()
        def failure = new IllegalStateException("failed")
        state.enqueue({ first } as IncrementalCall)
        state.enqueue({ second } as IncrementalCall)
        state.enqueue({ third } as IncrementalCall)
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>(3) {
            @Override
            void onNext(DelayedIncrementalPartialResult result) {
                super.onNext(result)
                if (result.incremental[0].label == "first") {
                    second.complete(DeferPayload.newDeferredItem().label("second").build())
                    third.completeExceptionally(failure)
                }
            }
        }
        def publisher = state.startDeferredCalls()
        publisher.subscribe(subscriber)

        when:
        first.complete(DeferPayload.newDeferredItem().label("first").build())

        then:
        subscriber.events.collect { it.incremental[0].label } == ["first", "second"]
        subscriber.throwable == failure
        state.startDeferredCalls().is(publisher)
    }

    def "a synchronous failure during eager execution leaves the next call in the queue"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def failure = startAll ? new AbortExecutionException("stop") : new IllegalStateException("Failed to start a deferred call")
        def done = { CompletableFuture.completedFuture(DeferPayload.newDeferredItem().build()) } as IncrementalCall
        def failing = { throw failure } as IncrementalCall
        def sibling = Mock(IncrementalCall)
        def calls = [done, failing, sibling]
        if (subscribed) {
            incrementalCallState.startDeferredCalls().subscribe(new TestSubscriber())
        }

        when:
        if (startAll) {
            incrementalCallState.enqueue(calls)
            incrementalCallState.startDrainingNow()
        } else {
            incrementalCallState.schedule(calls, null, true)
        }

        then:
        def error = thrown(RuntimeException)
        error == failure
        0 * sibling.invoke()

        when:
        incrementalCallState.startDrainingNow()

        then:
        1 * sibling.invoke() >> new CompletableFuture()

        where:
        startAll | subscribed
        true     | false
        false    | false
        false    | true
    }

    def "calls within calls are enqueued correctly"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThreadCallWithinCall(incrementalCallState, "A", "A_Child", 500, "/a"))
        incrementalCallState.enqueue(offThreadCallWithinCall(incrementalCallState, "B", "B_Child", 300, "/b"))
        incrementalCallState.enqueue(offThreadCallWithinCall(incrementalCallState, "C", "C_Child", 100, "/c"))

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(6, results)
        results[0].incremental[0].data["c"] == "C"
        results[1].incremental[0].data["c_child"] == "C_Child"
        results[2].incremental[0].data["b"] == "B"
        results[3].incremental[0].data["a"] == "A"
        results[4].incremental[0].data["b_child"] == "B_Child"
        results[5].incremental[0].data["a_child"] == "A_Child"
    }

    def "stops at first exception encountered"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread("A", 100, "/field/path"))
        incrementalCallState.enqueue(offThread("Bang", 50, "/field/path")) // <-- will throw exception
        incrementalCallState.enqueue(offThread("C", 10, "/field/path"))

        when:
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>() {
            @Override
            void onComplete() {
                assert false, "This should not be called!"
            }
        }
        incrementalCallState.startDeferredCalls().subscribe(subscriber)

        Awaitility.await().untilTrue(subscriber.isDone())

        def results = subscriber.getEvents()
        def thrown = subscriber.getThrowable()

        then:
        thrown.message == "java.lang.RuntimeException: Bang"
        results[0].incremental[0].data["c"] == "C"
    }

    def "partial cancellation keeps only completed calls for surviving list elements"() {
        given:
        def state = new IncrementalCallState()
        def cancellation = new CompletableFuture<Void>()
        state.enablePartialResults(cancellation)
        def pending = new CompletableFuture<DeferPayload>()
        def failure = new CompletableFuture<DeferPayload>()
        def kept = DeferPayload.newDeferredItem().path(["posts", 0]).data([comments: [[id: 1]]]).build()
        def child = DeferPayload.newDeferredItem().path(["posts", 0, "comments", 0]).data(null).build()
        def custom = Mock(graphql.incremental.IncrementalPayload) {
            getPath() >> ["posts", 0]
        }
        state.enqueue({ CompletableFuture.completedFuture(kept) } as IncrementalCall)
        state.enqueue({ CompletableFuture.completedFuture(child) } as IncrementalCall)
        state.enqueue({ CompletableFuture.completedFuture(custom) } as IncrementalCall)
        [["posts", 1], ["posts", 2], ["posts", -1], ["missing", 0], ["posts", 0, "comments", 0, "author"]].each { path ->
            def dropped = DeferPayload.newDeferredItem().path(path).data([name: "missing"]).build()
            state.enqueue({ CompletableFuture.completedFuture(dropped) } as IncrementalCall)
        }
        state.enqueue({ pending } as IncrementalCall)
        state.enqueue({
            cancellation.complete(null)
            state.onInitialResult()
            failure
        } as IncrementalCall)
        def skipped = Mock(IncrementalCall)
        state.enqueue(skipped)

        when:
        state.startDrainingNow()
        state.schedule([skipped], null, true)
        failure.completeExceptionally(new IllegalStateException("too late"))
        state.markIncomplete(new AlternativeCallContext(2, 1), ResultPath.parse("/posts[0]/comments[0]"))
        def publisher = state.startDeferredCalls([posts: [[id: 1], null]])
        pending.complete(kept)
        state.enqueue(skipped)
        def results = subscribeAndWaitCalls(publisher)

        then:
        0 * skipped.invoke()
        assertResultsSizeAndHasNextRule(3, results)
        results*.incremental == [[kept], [child], [custom]]
    }

    def "repeated access does not start a publisher for a discarded patch"() {
        given:
        def state = new IncrementalCallState()
        def cancellation = new CompletableFuture<Void>()
        state.enablePartialResults(cancellation)
        def payload = DeferPayload.newDeferredItem().path(["post"]).data([id: 1]).build()
        state.enqueue({ CompletableFuture.completedFuture(payload) } as IncrementalCall)
        state.startDrainingNow()

        when:
        cancellation.complete(null)
        state.onInitialResult()
        def publisher = state.startDeferredCalls([post: null])

        then:
        publisher == null
        state.startDeferredCalls([post: null]) == publisher
    }

    def "partial result capture preserves unrelated deferred failures"() {
        given:
        def state = new IncrementalCallState()
        def cancellation = new CompletableFuture<Void>()
        state.enablePartialResults(cancellation)
        def abort = new AbortExecutionException("cancelled")
        state.enqueue({ CompletableFuture.failedFuture(failure) } as IncrementalCall)
        state.enqueue({
            if (!partial) {
                state.onInitialResult()
            }
            cancellation.complete(null)
            CompletableFuture.failedFuture(abort)
        } as IncrementalCall)

        when:
        state.startDrainingNow()
        if (partial) {
            state.onInitialResult()
        }
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        state.startDeferredCalls([id: 1]).subscribe(subscriber)

        then:
        subscriber.throwable == (partial ? failure : abort)

        where:
        partial | failure
        true    | new AbortExecutionException("budget exceeded")
        true    | new IllegalStateException("failed")
        false   | new AbortExecutionException("budget exceeded")
    }

    def "you can cancel the subscription"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread("A", 100, "/field/path")) // <-- will finish last
        incrementalCallState.enqueue(offThread("B", 50, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread("C", 10, "/field/path")) // <-- will finish first

        when:
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>() {
            @Override
            void onNext(DelayedIncrementalPartialResult executionResult) {
                this.getEvents().add(executionResult)
                subscription.cancel()
                this.isDone().set(true)
            }
        }
        incrementalCallState.startDeferredCalls().subscribe(subscriber)

        Awaitility.await().untilTrue(subscriber.isDone())
        def results = subscriber.getEvents()

        then:
        results.size() == 1
        results[0].incremental[0].data["c"] == "C"
        // Cancelling the subscription will result in an invalid state.
        // The last result item will have "hasNext=true" (but there will be no next)
        results[0].hasNext
    }

    def "you can't subscribe twice"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread("A", 100, "/field/path"))
        incrementalCallState.enqueue(offThread("Bang", 50, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread("C", 10, "/field/path")) // <-- will finish first

        when:
        def subscriber1 = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        def subscriber2 = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        incrementalCallState.startDeferredCalls().subscribe(subscriber1)
        incrementalCallState.startDeferredCalls().subscribe(subscriber2)

        then:
        subscriber2.throwable != null
        subscriber2.throwable.message == "This publisher only supports one subscriber"
    }

    def "indicates if there are any defers present"() {
        given:
        def incrementalCallState = new IncrementalCallState()

        when:
        def deferPresent1 = incrementalCallState.getIncrementalCallsDetected()

        then:
        !deferPresent1

        when:
        incrementalCallState.enqueue(offThread("A", 100, "/field/path"))
        def deferPresent2 = incrementalCallState.getIncrementalCallsDetected()

        then:
        deferPresent2
    }

    def "multiple fields are part of the same call"() {
        given: "a DeferredCall that contains resolution of multiple fields"
        def call1 = new Supplier<CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult>>() {
            @Override
            CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult> get() {
                return CompletableFuture.supplyAsync({
                    Thread.sleep(10)
                    new DeferredFragmentCall.FieldWithExecutionResult("call1", new ExecutionResultImpl("Call 1", []))
                })
            }
        }

        def call2 = new Supplier<CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult>>() {
            @Override
            CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult> get() {
                return CompletableFuture.supplyAsync({
                    Thread.sleep(100)
                    new DeferredFragmentCall.FieldWithExecutionResult("call2", new ExecutionResultImpl("Call 2", []))
                })
            }
        }

        def deferredCall = new DeferredFragmentCall(null, ResultPath.parse("/field/path"), [call1, call2], new AlternativeCallContext())

        when:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(deferredCall)

        def results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(1, results)
        results[0].incremental[0].data["call1"] == "Call 1"
        results[0].incremental[0].data["call2"] == "Call 2"
    }

    def "race conditions should not impact the calculation of the hasNext value"() {
        given: "calls that have the same sleepTime"
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread("A", 10, "/field/path")) // <-- will finish last
        incrementalCallState.enqueue(offThread("B", 10, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread("C", 10, "/field/path")) // <-- will finish first

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then: "hasNext placement should be deterministic - only the last event published should have 'hasNext=true'"
        assertResultsSizeAndHasNextRule(3, results)

        then: "but the actual order or publish events is non-deterministic - they all have the same latency (sleepTime)."
        results.any { it.incremental[0].data["a"] == "A" }
        results.any { it.incremental[0].data["b"] == "B" }
        results.any { it.incremental[0].data["c"] == "C" }
    }

    def "nothing happens until the publisher is subscribed to"() {

        def startingValue = "*"
        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread({ -> startingValue + "A" }, 100, "/field/path")) // <-- will finish last
        incrementalCallState.enqueue(offThread({ -> startingValue + "B" }, 50, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread({ -> startingValue + "C" }, 10, "/field/path")) // <-- will finish first

        when:

        // get the publisher but not work has been done here
        def publisher = incrementalCallState.startDeferredCalls()
        // we are changing a side effect after the publisher is created
        startingValue = "_"

        // subscription wll case the queue publisher to start draining the queue
        List<DelayedIncrementalPartialResult> results = subscribeAndWaitCalls(publisher)

        then:
        assertResultsSizeAndHasNextRule(3, results)
        results[0].incremental[0].data["_c"] == "_C"
        results[1].incremental[0].data["_b"] == "_B"
        results[2].incremental[0].data["_a"] == "_A"
    }

    def "can swap threads on subscribe"() {

        given:
        def incrementalCallState = new IncrementalCallState()
        incrementalCallState.enqueue(offThread({ -> "A" }, 100, "/field/path")) // <-- will finish last
        incrementalCallState.enqueue(offThread({ -> "B" }, 50, "/field/path")) // <-- will finish second
        incrementalCallState.enqueue(offThread({ -> "C" }, 10, "/field/path")) // <-- will finish first

        when:

        // get the publisher but not work has been done here
        def publisher = incrementalCallState.startDeferredCalls()

        def threadFactory = new ThreadFactory() {
            @Override
            Thread newThread(Runnable r) {
                return new Thread(r, "SubscriberThread")
            }
        }
        def executor = Executors.newSingleThreadExecutor(threadFactory)

        def subscribeThreadName = ""
        Callable<?> callable = new Callable<Object>() {
            @Override
            Object call() throws Exception {
                subscribeThreadName = Thread.currentThread().getName()
                def listOfResults = subscribeAndWaitCalls(publisher)
                return listOfResults
            }
        }
        def future = executor.submit(callable)

        Awaitility.await().until { future.isDone() }

        then:
        def results = future.get()

        // we subscribed on our other thread
        subscribeThreadName == "SubscriberThread"

        assertResultsSizeAndHasNextRule(3, results)
        results[0].incremental[0].data["c"] == "C"
        results[1].incremental[0].data["b"] == "B"
        results[2].incremental[0].data["a"] == "A"
    }

    def "child call is delivered after its parent call even when child completes first"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def parentCall = offThread("Parent", 150, "/obj")
        def childCall = offThread("Child", 10, "/obj/inner")
        def siblingCall = offThread("Sibling", 30, "/other")

        incrementalCallState.enqueue(parentCall)
        incrementalCallState.enqueue(childCall, parentCall.getAlternativeCallContext())
        incrementalCallState.enqueue(siblingCall)

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(3, results)
        results[0].incremental[0].data["sibling"] == "Sibling"
        results[1].incremental[0].data["parent"] == "Parent"
        results[2].incremental[0].data["child"] == "Child"
    }

    def "a discarded child cannot terminate a sibling's stream"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def ancestor = new CompletableFuture<DeferPayload>()
        def parent = new CompletableFuture<DeferPayload>()
        def child = new CompletableFuture<DeferPayload>()
        def sibling = new CompletableFuture<DeferPayload>()
        def ancestorContext = new AlternativeCallContext()
        def ancestorCall = Stub(DeferredFragmentCall) {
            getAlternativeCallContext() >> ancestorContext
            invoke() >> ancestor
        }
        def parentContext = new AlternativeCallContext()
        def parentCall = Stub(DeferredFragmentCall) {
            getAlternativeCallContext() >> parentContext
            invoke() >> parent
        }
        incrementalCallState.enqueue(ancestorCall)
        incrementalCallState.enqueue(parentCall, ancestorContext)
        def nullParent = DeferPayload.newDeferredItem().data(null).build()
        def failure = new IllegalStateException("discarded")
        incrementalCallState.enqueue({
            if (synchronous) {
                parent.complete(nullParent)
                throw failure
            }
            child
        } as IncrementalCall, parentContext)
        incrementalCallState.enqueue({ sibling } as IncrementalCall)
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        if (synchronous) {
            incrementalCallState.startDrainingNow()
        }
        incrementalCallState.startDeferredCalls().subscribe(subscriber)

        when:
        if (!synchronous) {
            parent.complete(nullParent)
            child.completeExceptionally(failure)
        }
        ancestor.complete(DeferPayload.newDeferredItem().data([value: "ancestor"]).build())
        sibling.complete(DeferPayload.newDeferredItem().data([value: "sibling"]).build())

        then:
        subscriber.isCompleted()
        assertResultsSizeAndHasNextRule(3, subscriber.events)
        subscriber.events.collect { it.incremental[0].data } == [[value: "ancestor"], null, [value: "sibling"]]

        where:
        synchronous << [true, false]
    }

    def "a shared child loses its ancestor before the last parent is enqueued"() {
        given:
        def state = new IncrementalCallState()
        def ancestor = new AlternativeCallContext(1, 1)
        def first = new AlternativeCallContext(2, 1)
        def second = new AlternativeCallContext(2, 1)
        def child = new AlternativeCallContext(2, 1)
        first.addSharedField("child", child)
        second.addSharedField("child", child)

        def result = new CompletableFuture<DeferPayload>()
        def root = Stub(DeferredFragmentCall) {
            getAlternativeCallContext() >> ancestor
            invoke() >> result
        }
        def box = ResultPath.parse("/box")
        state.enqueue(root)
        state.enqueue(new DeferredFragmentCall("first", box, [], first), ancestor)
        state.enqueue(new DeferredFragmentCall("nested", box.segment("child"), [], new AlternativeCallContext(3, 1)), first)
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        state.startDeferredCalls().subscribe(subscriber)

        when:
        def failed = DeferPayload.newDeferredItem().data(null).build()
        result.complete(failed)
        state.enqueue(new DeferredFragmentCall("second", box, [], second), ancestor)

        then:
        subscriber.isCompleted()
        subscriber.events*.hasNext() == [false]
        subscriber.events[0].incremental == [failed]
    }

    def "a null parent skips queued and newly discovered descendants"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def parentContext = new AlternativeCallContext()
        def parent = Stub(DeferredFragmentCall) {
            getAlternativeCallContext() >> parentContext
            invoke() >> CompletableFuture.completedFuture(DeferPayload.newDeferredItem().data(null).build())
        }
        def child = Mock(IncrementalCall)
        incrementalCallState.enqueue(parent)
        incrementalCallState.enqueue(child, parentContext)

        when:
        def results = startAndWaitCalls(incrementalCallState)
        incrementalCallState.enqueue(child, parentContext)
        incrementalCallState.startDrainingNow()

        then:
        0 * child.invoke()
        assertResultsSizeAndHasNextRule(1, results)
    }

    def "call with an unregistered parent context is not blocked"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def unregisteredContext = new AlternativeCallContext()
        incrementalCallState.enqueue(offThread("A", 10, "/field/path"), unregisteredContext)

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(1, results)
        results[0].incremental[0].data["a"] == "A"
    }

    def "child call completing after its parent call is emitted immediately"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def parentCall = offThread("Parent", 10, "/obj")
        def childCall = offThread("Child", 100, "/obj/inner")

        incrementalCallState.enqueue(parentCall)
        incrementalCallState.enqueue(childCall, parentCall.getAlternativeCallContext())

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(2, results)
        results[0].incremental[0].data["parent"] == "Parent"
        results[1].incremental[0].data["child"] == "Child"
    }

    def "collection of non-deferred incremental calls can be enqueued and emitted"() {
        given:
        def incrementalCallState = new IncrementalCallState()
        def payload = Mock(graphql.incremental.IncrementalPayload)
        def customCall = new IncrementalCall<graphql.incremental.IncrementalPayload>() {
            @Override
            CompletableFuture<graphql.incremental.IncrementalPayload> invoke() {
                return CompletableFuture.completedFuture(payload)
            }
        }

        incrementalCallState.enqueue([customCall])

        when:
        List<DelayedIncrementalPartialResult> results = startAndWaitCalls(incrementalCallState)

        then:
        assertResultsSizeAndHasNextRule(1, results)
        results[0].incremental[0] == payload
    }

    private static DeferredFragmentCall offThread(String data, int sleepTime, String path) {
        offThread(() -> data, sleepTime, path)
    }

    private static DeferredFragmentCall offThread(Supplier<String> dataSupplier, int sleepTime, String path) {
        def callSupplier = new Supplier<CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult>>() {
            @Override
            CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult> get() {
                return CompletableFuture.supplyAsync({
                    Thread.sleep(sleepTime)
                    String data = dataSupplier.get()
                    if (data == "Bang") {
                        throw new RuntimeException(data)
                    }
                    new DeferredFragmentCall.FieldWithExecutionResult(data.toLowerCase(), new ExecutionResultImpl(data, []))
                })
            }
        }

        return new DeferredFragmentCall(null, ResultPath.parse(path), [callSupplier], new AlternativeCallContext())
    }

    private static DeferredFragmentCall offThreadCallWithinCall(IncrementalCallState incrementalCallState, String dataParent, String dataChild, int sleepTime, String path) {
        def callSupplier = new Supplier<CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult>>() {
            @Override
            CompletableFuture<DeferredFragmentCall.FieldWithExecutionResult> get() {
                CompletableFuture.supplyAsync({
                    Thread.sleep(sleepTime)
                    incrementalCallState.enqueue(offThread(dataChild, sleepTime, path))
                    new DeferredFragmentCall.FieldWithExecutionResult(dataParent.toLowerCase(), new ExecutionResultImpl(dataParent, []))
                })
            }
        }
        return new DeferredFragmentCall(null, ResultPath.parse("/field/path"), [callSupplier], new AlternativeCallContext())
    }

    private static void assertResultsSizeAndHasNextRule(int expectedSize, List<DelayedIncrementalPartialResult> results) {
        assert results.size() == expectedSize

        for (def i = 0; i < results.size(); i++) {
            def isLastResult = i == results.size() - 1
            def hasNext = results[i].hasNext()

            assert (hasNext && !isLastResult)
                    || (!hasNext && isLastResult)
        }
    }

    private static List<DelayedIncrementalPartialResult> startAndWaitCalls(IncrementalCallState incrementalCallState) {
        def publisher = incrementalCallState.startDeferredCalls()
        return subscribeAndWaitCalls(publisher)
    }

    private static List<DelayedIncrementalPartialResult> subscribeAndWaitCalls(Publisher<DelayedIncrementalPartialResult> publisher) {
        def subscriber = new CapturingSubscriber<DelayedIncrementalPartialResult>()
        publisher.subscribe(subscriber)
        Awaitility.await().untilTrue(subscriber.isDone())
        if (subscriber.throwable != null) {
            throw new RuntimeException(subscriber.throwable)
        }
        return subscriber.getEvents()
    }
}
