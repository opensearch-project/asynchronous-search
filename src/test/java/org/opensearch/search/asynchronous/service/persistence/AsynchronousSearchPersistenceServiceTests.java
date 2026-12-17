/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.search.asynchronous.service.persistence;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.ResourceNotFoundException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.support.replication.ClusterStateCreationUtils;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.cluster.routing.Preference;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.DocumentMissingException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.search.asynchronous.context.persistence.AsynchronousSearchPersistenceModel;
import org.opensearch.search.asynchronous.plugin.AsynchronousSearchPlugin;
import org.opensearch.search.asynchronous.service.AsynchronousSearchPersistenceService;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.client.NoOpClient;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.opensearch.search.asynchronous.service.AsynchronousSearchPersistenceService.ASYNC_SEARCH_RESPONSE_INDEX;

/** Tests the requests the persistence service issues, without a cluster. */
public class AsynchronousSearchPersistenceServiceTests extends OpenSearchTestCase {

    public void testGetResponseIsARealtimeGetOnTheResponseIndexOnly() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterStateCreationUtils.stateWithActivePrimary(AsynchronousSearchPersistenceService.ASYNC_SEARCH_RESPONSE_INDEX, true, 0)
            );
            AtomicReference<ActionRequest> issued = new AtomicReference<>();
            NoOpClient client = new NoOpClient(threadPool) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    issued.set(request);
                }
            };
            AsynchronousSearchPersistenceService persistenceService = new AsynchronousSearchPersistenceService(
                client,
                clusterService,
                threadPool
            );

            persistenceService.getResponse("id", null, ActionListener.wrap(r -> {}, e -> {}));

            GetRequest getRequest = (GetRequest) issued.get();
            assertNotNull("getResponse must issue a GET", getRequest);
            assertTrue("getResponse must ask for a realtime GET to see a response stored a moment ago", getRequest.realtime());
            assertArrayEquals(
                "getResponse must name only the response index",
                new String[] { AsynchronousSearchPersistenceService.ASYNC_SEARCH_RESPONSE_INDEX },
                getRequest.indices()
            );
            assertTrue(
                "the response index must be a system index the plugin registers",
                new AsynchronousSearchPlugin().getSystemIndexDescriptors(Settings.EMPTY)
                    .stream()
                    .anyMatch(descriptor -> descriptor.matchesIndexPattern(getRequest.index()))
            );
            assertFalse("a realtime GET needs no refresh", getRequest.refresh());
        } finally {
            clusterService.close();
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        }
    }

    // With the security plugin on, delete and keep-alive update used to send a Painless update script that checked the
    // caller's backend roles. They now GET the document, check with UserAuthUtils.isUserValid and write with
    // if_seq_no / if_primary_term. The tests below pin the requests issued and the result for each outcome.

    private static final String ID = "id";
    private static final long SEQ_NO = 7;
    private static final long PRIMARY_TERM = 3;
    // epoch millis, large enough to be parsed back from JSON as longs like real documents
    private static final long START = 1_700_000_000_000L;
    private static final long OLD_EXPIRATION = START + 1_000;
    private static final long NEW_EXPIRATION = START + 2_000;
    private static final ShardId SHARD_ID = new ShardId(ASYNC_SEARCH_RESPONSE_INDEX, "_na_", 0);

    private static final User OWNER = new User("owner", Arrays.asList("role1", "role2"), Arrays.asList("r"), Collections.emptyList());
    private static final User OWNER_WITH_MORE_ROLES = new User(
        "other",
        Arrays.asList("role2", "role1", "role3"),
        Collections.emptyList(),
        Collections.emptyList()
    );
    private static final User STRANGER = new User("stranger", Arrays.asList("role1"), Collections.emptyList(), Collections.emptyList());

    /** A client that records every request and answers it from a queue of canned responses. */
    private static class ScriptedClient extends NoOpClient {
        final List<ActionRequest> requests = new ArrayList<>();
        final Deque<Function<ActionRequest, Object>> answers = new ArrayDeque<>();

        ScriptedClient(ThreadPool threadPool) {
            super(threadPool);
        }

        ScriptedClient then(Function<ActionRequest, Object> answer) {
            answers.add(answer);
            return this;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            requests.add(request);
            Function<ActionRequest, Object> answer = answers.poll();
            if (answer == null) {
                listener.onFailure(new IllegalStateException("unexpected request " + request));
                return;
            }
            Object result = answer.apply(request);
            if (result instanceof Exception) {
                listener.onFailure((Exception) result);
            } else {
                listener.onResponse((Response) result);
            }
        }

        <T extends ActionRequest> List<T> requestsOf(Class<T> type) {
            List<T> list = new ArrayList<>();
            for (ActionRequest request : requests) {
                if (type.isInstance(request)) {
                    list.add(type.cast(request));
                }
            }
            return list;
        }
    }

    private static Map<String, Object> source(User storedUser, boolean includeUserField, long expirationTimeMillis) {
        Map<String, Object> source = new HashMap<>();
        source.put(AsynchronousSearchPersistenceService.START_TIME_MILLIS, START);
        source.put(AsynchronousSearchPersistenceService.EXPIRATION_TIME_MILLIS, expirationTimeMillis);
        source.put(AsynchronousSearchPersistenceService.RESPONSE, "response");
        if (includeUserField) {
            if (storedUser == null) {
                source.put(AsynchronousSearchPersistenceService.USER, null);
            } else {
                Map<String, Object> user = new HashMap<>();
                user.put(User.NAME_FIELD, storedUser.getName());
                user.put(User.BACKEND_ROLES_FIELD, storedUser.getBackendRoles());
                user.put(User.ROLES_FIELD, storedUser.getRoles());
                user.put(User.CUSTOM_ATTRIBUTE_NAMES_FIELD, Collections.emptyList());
                source.put(AsynchronousSearchPersistenceService.USER, user);
            }
        }
        return source;
    }

    private static BytesReference bytes(Map<String, Object> source) {
        try {
            return BytesReference.bytes(XContentFactory.jsonBuilder().map(source));
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Function<ActionRequest, Object> found(Map<String, Object> source, long seqNo) {
        return r -> new GetResponse(
            new GetResult(ASYNC_SEARCH_RESPONSE_INDEX, ID, seqNo, PRIMARY_TERM, 1, true, bytes(source), null, null)
        );
    }

    private static Function<ActionRequest, Object> found(User storedUser) {
        return found(source(storedUser, true, OLD_EXPIRATION), SEQ_NO);
    }

    private static Function<ActionRequest, Object> notFound() {
        return r -> new GetResponse(
            new GetResult(ASYNC_SEARCH_RESPONSE_INDEX, ID, SequenceNumbers.UNASSIGNED_SEQ_NO, 0, -1, false, null, null, null)
        );
    }

    private static Function<ActionRequest, Object> deleted(boolean found) {
        return r -> new DeleteResponse(SHARD_ID, ID, SEQ_NO + 1, PRIMARY_TERM, 2, found);
    }

    private static Function<ActionRequest, Object> updated(long expirationTimeMillis, User storedUser) {
        return r -> {
            UpdateResponse response = new UpdateResponse(SHARD_ID, ID, SEQ_NO + 1, PRIMARY_TERM, 2, DocWriteResponse.Result.UPDATED);
            response.setGetResult(
                new GetResult(
                    ASYNC_SEARCH_RESPONSE_INDEX,
                    ID,
                    SEQ_NO + 1,
                    PRIMARY_TERM,
                    2,
                    true,
                    bytes(source(storedUser, true, expirationTimeMillis)),
                    null,
                    null
                )
            );
            return response;
        };
    }

    private static Function<ActionRequest, Object> failWith(Exception e) {
        return r -> e;
    }

    private static Function<ActionRequest, Object> versionConflict() {
        return failWith(new VersionConflictEngineException(SHARD_ID, ID, "concurrent change"));
    }

    private interface ServiceTest {
        void run(ScriptedClient client, AsynchronousSearchPersistenceService service) throws Exception;
    }

    private void withService(ServiceTest test) throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterStateCreationUtils.stateWithActivePrimary(ASYNC_SEARCH_RESPONSE_INDEX, true, 0)
            );
            ScriptedClient client = new ScriptedClient(threadPool);
            test.run(client, new AsynchronousSearchPersistenceService(client, clusterService, threadPool));
        } finally {
            clusterService.close();
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        }
    }

    private static <T> AtomicReference<Object> capture(java.util.function.Consumer<ActionListener<T>> call) {
        AtomicReference<Object> outcome = new AtomicReference<>();
        call.accept(ActionListener.wrap(outcome::set, outcome::set));
        assertNotNull("listener must be completed", outcome.get());
        return outcome;
    }

    private static void assertForbidden(Object outcome) {
        assertTrue("expected a security exception, got " + outcome, outcome instanceof OpenSearchSecurityException);
        assertEquals(RestStatus.FORBIDDEN, ((OpenSearchSecurityException) outcome).status());
    }

    private static void assertPrimaryRealtimeGet(GetRequest get) {
        assertEquals(ASYNC_SEARCH_RESPONSE_INDEX, get.index());
        assertEquals(ID, get.id());
        assertTrue(get.realtime());
        // refresh too, in case the security plugin turns the GET into a non-realtime read
        assertTrue(get.refresh());
        assertEquals(Preference.PRIMARY.type(), get.preference());
    }

    private static void assertNoScripts(ScriptedClient client) {
        for (UpdateRequest update : client.requestsOf(UpdateRequest.class)) {
            assertNull("no script may be sent", update.script());
        }
    }

    public void testDeleteByOwnerDeletesTheVersionThatWasChecked() throws Exception {
        for (User caller : Arrays.asList(OWNER, OWNER_WITH_MORE_ROLES)) {
            withService((client, service) -> {
                client.then(found(OWNER)).then(deleted(true));
                Object outcome = capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, caller, l)).get();
                assertEquals(Boolean.TRUE, outcome);
                assertPrimaryRealtimeGet(client.requestsOf(GetRequest.class).get(0));
                DeleteRequest delete = client.requestsOf(DeleteRequest.class).get(0);
                assertEquals(ID, delete.id());
                assertEquals(SEQ_NO, delete.ifSeqNo());
                assertEquals(PRIMARY_TERM, delete.ifPrimaryTerm());
                assertTrue(client.requestsOf(UpdateRequest.class).isEmpty());
            });
        }
    }

    public void testDeleteOfDocumentWithoutUserOrRolesIsAllowed() throws Exception {
        // the script allowed the delete when ctx._source.user or ctx._source.user.backend_roles was null
        User noRoles = new User("u", null, null, Collections.<String>emptyList());
        for (Map<String, Object> source : Arrays.asList(
            source(null, false, OLD_EXPIRATION),
            source(null, true, OLD_EXPIRATION),
            source(noRoles, true, OLD_EXPIRATION)
        )) {
            withService((client, service) -> {
                client.then(found(source, SEQ_NO)).then(deleted(true));
                assertEquals(Boolean.TRUE, capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, STRANGER, l)).get());
            });
        }
    }

    public void testDeleteByOtherUserIsForbiddenAndDeletesNothing() throws Exception {
        withService((client, service) -> {
            client.then(found(OWNER));
            assertForbidden(capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, STRANGER, l)).get());
            assertEquals(1, client.requests.size());
        });
    }

    public void testDeleteOfMissingDocumentIsResourceNotFound() throws Exception {
        withService((client, service) -> {
            client.then(notFound());
            assertTrue(
                capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, OWNER, l)).get() instanceof ResourceNotFoundException
            );
            assertEquals(1, client.requests.size());
        });
        // deleted between the GET and the delete
        withService((client, service) -> {
            client.then(found(OWNER)).then(deleted(false));
            assertTrue(
                capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, OWNER, l)).get() instanceof ResourceNotFoundException
            );
        });
    }

    public void testDeleteOfConcurrentlyChangedDocumentRereadsAndRechecks() throws Exception {
        // changed between the read and the delete (e.g. a concurrent keep-alive): re-read, re-check, delete the new version
        withService((client, service) -> {
            client.then(found(OWNER))
                .then(versionConflict())
                .then(found(source(OWNER, true, OLD_EXPIRATION + 1), SEQ_NO + 5))
                .then(deleted(true));
            assertEquals(Boolean.TRUE, capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, OWNER, l)).get());
            List<DeleteRequest> deletes = client.requestsOf(DeleteRequest.class);
            assertEquals(2, deletes.size());
            assertEquals(SEQ_NO + 5, deletes.get(1).ifSeqNo());
        });
        // deleted concurrently: the re-check finds nothing
        withService((client, service) -> {
            client.then(found(OWNER)).then(versionConflict()).then(notFound());
            assertTrue(
                capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, OWNER, l)).get() instanceof ResourceNotFoundException
            );
        });
        // keeps conflicting: gives up after as many retries as keep-alive
        withService((client, service) -> {
            for (int i = 0; i < 6; i++) {
                client.then(found(OWNER)).then(versionConflict());
            }
            assertTrue(
                capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, OWNER, l)).get() instanceof VersionConflictEngineException
            );
            assertEquals(6, client.requestsOf(DeleteRequest.class).size());
            assertTrue(client.answers.isEmpty());
        });
    }

    public void testDeleteWithoutSecurityIsAPlainDelete() throws Exception {
        withService((client, service) -> {
            client.then(deleted(true));
            assertEquals(Boolean.TRUE, capture((ActionListener<Boolean> l) -> service.deleteResponse(ID, null, l)).get());
            DeleteRequest delete = client.requestsOf(DeleteRequest.class).get(0);
            assertEquals(SequenceNumbers.UNASSIGNED_SEQ_NO, delete.ifSeqNo());
            assertEquals(1, client.requests.size());
        });
    }

    public void testUpdateByOwnerWritesTheVersionThatWasChecked() throws Exception {
        for (User caller : Arrays.asList(OWNER, OWNER_WITH_MORE_ROLES)) {
            withService((client, service) -> {
                client.then(found(OWNER)).then(updated(NEW_EXPIRATION, OWNER));
                Object outcome = capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, caller, l)
                ).get();
                assertEquals(new AsynchronousSearchPersistenceModel(START, NEW_EXPIRATION, "response", null, OWNER), outcome);
                assertPrimaryRealtimeGet(client.requestsOf(GetRequest.class).get(0));
                UpdateRequest update = client.requestsOf(UpdateRequest.class).get(0);
                assertNoScripts(client);
                assertEquals(SEQ_NO, update.ifSeqNo());
                assertEquals(PRIMARY_TERM, update.ifPrimaryTerm());
                assertEquals(0, update.retryOnConflict());
                assertFalse(update.detectNoop());
                assertTrue(update.fetchSource().fetchSource());
                assertEquals(
                    Collections.singletonMap(AsynchronousSearchPersistenceService.EXPIRATION_TIME_MILLIS, NEW_EXPIRATION),
                    update.doc().sourceAsMap()
                );
                assertNull(update.validate());
            });
        }
    }

    public void testUpdateByOtherUserIsForbiddenAndWritesNothing() throws Exception {
        withService((client, service) -> {
            client.then(found(OWNER));
            assertForbidden(
                capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, STRANGER, l)
                ).get()
            );
            assertEquals(1, client.requests.size());
        });
    }

    public void testUpdateOfMissingDocumentIsResourceNotFound() throws Exception {
        withService((client, service) -> {
            client.then(notFound());
            assertTrue(
                capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, OWNER, l)
                ).get() instanceof ResourceNotFoundException
            );
            assertEquals(1, client.requests.size());
        });
        // deleted between the GET and the update
        withService((client, service) -> {
            client.then(found(OWNER)).then(failWith(new DocumentMissingException(SHARD_ID, ID)));
            assertTrue(
                capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, OWNER, l)
                ).get() instanceof ResourceNotFoundException
            );
            assertEquals(2, client.requests.size());
        });
    }

    public void testUpdateOfConcurrentlyChangedDocumentRereadsAndRechecks() throws Exception {
        withService((client, service) -> {
            client.then(found(OWNER))
                .then(versionConflict())
                .then(found(source(OWNER, true, OLD_EXPIRATION + 1), SEQ_NO + 5))
                .then(updated(NEW_EXPIRATION, OWNER));
            Object outcome = capture(
                (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, OWNER, l)
            ).get();
            assertEquals(new AsynchronousSearchPersistenceModel(START, NEW_EXPIRATION, "response", null, OWNER), outcome);
            List<UpdateRequest> updates = client.requestsOf(UpdateRequest.class);
            assertEquals(2, updates.size());
            assertEquals(SEQ_NO + 5, updates.get(1).ifSeqNo());
        });
        // the re-check sees the document deleted
        withService((client, service) -> {
            client.then(found(OWNER)).then(versionConflict()).then(notFound());
            assertTrue(
                capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, OWNER, l)
                ).get() instanceof ResourceNotFoundException
            );
        });
    }

    public void testUpdateGivesUpAfterAsManyRetriesAsRetryOnConflict() throws Exception {
        // the scripted update ran with retry_on_conflict 5: six attempts, then the conflict reaches the caller
        withService((client, service) -> {
            for (int i = 0; i < 6; i++) {
                client.then(found(OWNER)).then(versionConflict());
            }
            assertTrue(
                capture(
                    (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, OWNER, l)
                ).get() instanceof VersionConflictEngineException
            );
            assertEquals(6, client.requestsOf(UpdateRequest.class).size());
            assertTrue(client.answers.isEmpty());
        });
    }

    public void testUpdateWithoutSecurityIsAPartialDocUpdateWithRetries() throws Exception {
        withService((client, service) -> {
            client.then(updated(NEW_EXPIRATION, null));
            Object outcome = capture(
                (ActionListener<AsynchronousSearchPersistenceModel> l) -> service.updateExpirationTime(ID, NEW_EXPIRATION, null, l)
            ).get();
            assertEquals(new AsynchronousSearchPersistenceModel(START, NEW_EXPIRATION, "response", null, null), outcome);
            assertEquals(1, client.requests.size());
            UpdateRequest update = client.requestsOf(UpdateRequest.class).get(0);
            assertNoScripts(client);
            assertEquals(5, update.retryOnConflict());
            assertEquals(SequenceNumbers.UNASSIGNED_SEQ_NO, update.ifSeqNo());
        });
    }
}
