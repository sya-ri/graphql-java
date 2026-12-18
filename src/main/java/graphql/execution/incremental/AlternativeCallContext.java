package graphql.execution.incremental;

import graphql.GraphQLError;
import graphql.Internal;
import graphql.VisibleForTesting;
import graphql.execution.ResultPath;
import graphql.incremental.DeferPayload;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static graphql.Assert.assertNotNull;

/**
 * Contains data relevant to the execution of a {@link DeferredFragmentCall} and Subscription events.
 * <p>
 * The responsibilities of this class are similar to {@link graphql.execution.ExecutionContext}, but restricted to the
 * execution of a deferred call (instead of the whole GraphQL execution like {@link graphql.execution.ExecutionContext}).
 * <p>
 * Some behaviours, like error capturing, need to be scoped to a single {@link DeferredFragmentCall} for deferred, because each defer payload
 * contains its own distinct list of errors.
 */
@Internal
public class AlternativeCallContext {

    private final int startLevel;
    private final int fields;
    private int pendingParents;
    private @Nullable AlternativeCallContext owner;
    private volatile boolean discarded;
    private Map<String, AlternativeCallContext> sharedFields = Collections.emptyMap();

    private final List<GraphQLError> errors = Collections.synchronizedList(new ArrayList<>());

    public AlternativeCallContext(int startLevel, int fields) {
        this.startLevel = startLevel;
        this.fields = fields;
    }

    @VisibleForTesting
    public AlternativeCallContext() {
        this.startLevel = 0;
        this.fields = 0;
    }

    public int getStartLevel() {
        return startLevel;
    }

    public int getFields() {
        return fields;
    }

    // A merged field is fetched by one fragment, but any fragment that delivers it can unblock its children.
    public void addSharedField(String key, AlternativeCallContext field) {
        if (sharedFields.isEmpty()) {
            sharedFields = new LinkedHashMap<>();
        }
        if (sharedFields.putIfAbsent(key, field) == null) {
            if (field.owner == null) {
                field.owner = this;
            }
            field.registerParent();
        }
    }

    public Collection<AlternativeCallContext> getSharedFields() {
        return sharedFields.values();
    }

    public AlternativeCallContext getDeliveryParent(ResultPath path) {
        if (sharedFields.isEmpty()) {
            return this;
        }
        return sharedFields.getOrDefault(getFieldPath(path).getSegmentName(), this);
    }

    // Find the deferred field even when a child is nested under list elements.
    public ResultPath getFieldPath(ResultPath path) {
        while (path.isListSegment() || path.getLevel() > startLevel) {
            path = assertNotNull(path.getParent());
        }
        return path;
    }

    public void registerParent() {
        pendingParents++;
    }

    public boolean isPending() {
        return pendingParents > 0;
    }

    public boolean isDiscarded() {
        return discarded;
    }

    public boolean removeParent() {
        if (pendingParents == 0) {
            return false;
        }
        pendingParents--;
        return pendingParents == 0;
    }

    public void discard() {
        pendingParents = 0;
        discarded = true;
    }

    public void release() {
        pendingParents = 0;
    }

    public void addError(ResultPath path, GraphQLError error) {
        addError(error);
        addSharedErrors(path, Collections.singletonList(error));
    }

    public void addErrors(ResultPath path, List<GraphQLError> errors) {
        if (errors.isEmpty()) {
            return;
        }
        addErrors(errors);
        addSharedErrors(path, errors);
    }

    // A shared fetch reports to the fragment that created it. Keep its errors separate
    // in case only another fragment survives partial cancellation.
    private void addSharedErrors(ResultPath path, List<GraphQLError> errors) {
        AlternativeCallContext field = getDeliveryParent(path);
        if (field != this) {
            field.addErrors(errors);
        }
    }

    // Prefer the original owner. Otherwise the first surviving fragment delivers the error.
    public void registerErrorRecipients(Map<AlternativeCallContext, AlternativeCallContext> recipients) {
        for (AlternativeCallContext field : sharedFields.values()) {
            if (field.owner == this) {
                recipients.put(field, this);
            } else {
                recipients.putIfAbsent(field, this);
            }
        }
    }

    public DeferPayload restoreSharedErrors(DeferPayload payload, Map<AlternativeCallContext, AlternativeCallContext> recipients) {
        List<GraphQLError> additionalErrors = new ArrayList<>();
        for (AlternativeCallContext field : sharedFields.values()) {
            if (field.owner != this && recipients.get(field) == this) {
                additionalErrors.addAll(field.errors);
            }
        }
        if (additionalErrors.isEmpty()) {
            return payload;
        }
        return DeferPayload.newDeferredItem().from(payload).addErrors(additionalErrors).build();
    }

    public void addErrors(List<GraphQLError> errors) {
        this.errors.addAll(errors);
    }

    public void addError(GraphQLError graphqlError) {
        errors.add(graphqlError);
    }

    /**
     * @return a list of errors that were encountered while executing this deferred call
     */
    public List<GraphQLError> getErrors() {
        return errors;
    }


}
