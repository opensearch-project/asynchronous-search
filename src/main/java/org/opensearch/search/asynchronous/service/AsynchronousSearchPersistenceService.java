/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.search.asynchronous.service;

import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.search.asynchronous.context.persistence.AsynchronousSearchPersistenceModel;
import org.opensearch.search.asynchronous.response.AcknowledgedResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.ExceptionsHelper;
import org.opensearch.ResourceAlreadyExistsException;
import org.opensearch.ResourceNotFoundException;
import org.opensearch.core.action.ActionListener;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.bulk.BackoffPolicy;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.index.IndexRequestBuilder;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.transport.client.Client;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.Preference;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.common.io.stream.NotSerializableExceptionWrapper;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.index.engine.DocumentMissingException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.DeleteByQueryAction;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.function.Consumer;

import static org.opensearch.search.asynchronous.utils.UserAuthUtils.isUserValid;
import static org.opensearch.search.asynchronous.utils.UserAuthUtils.parseUser;
import static org.opensearch.common.unit.TimeValue.timeValueMillis;

/**
 * Service that stores completed asynchronous search responses as documents in index, fetches asynchronous search response by id,
 * updates expiration time i.e. keep-alive and deletes asynchronous search responses.
 */
public class AsynchronousSearchPersistenceService {
    // Same budget as keep-alive: a concurrent keep-alive or delete between the read and the delete is re-checked
    private static final int DELETE_RETRIES_ON_CONFLICT = 5;

    public static final String EXPIRATION_TIME_MILLIS = "expiration_time_millis";
    public static final String START_TIME_MILLIS = "start_time_millis";
    public static final String RESPONSE = "response";
    public static final String ERROR = "error";
    public static final String USER = "user";

    private static final Logger logger = LogManager.getLogger(AsynchronousSearchPersistenceService.class);
    public static final String ASYNC_SEARCH_RESPONSE_INDEX = ".opendistro-asynchronous-search-response";
    /**
     * The backoff policy to use when saving a asynchronous search response fails. The total wait
     * time is 600000 milliseconds, ten minutes.
     */
    public static final BackoffPolicy STORE_BACKOFF_POLICY = BackoffPolicy.exponentialBackoff(timeValueMillis(250), 14);
    public static final String BACKEND_ROLES = "backend_roles";
    public static final String SETTING_INDEX_CODEC = "index.codec";
    public static final String BEST_COMPRESSION_CODEC = "best_compression";
    static final int UPDATE_RETRY_ON_CONFLICT = 5;

    // Every operation here targets the plugin's own system index, so this is expected to be a client that
    // runs as the plugin subject. Running as the caller would make persistence depend on whether the user
    // who happened to trigger it can reach a system index.
    private final Client client;
    private final ClusterService clusterService;
    private final ThreadPool threadPool;

    public AsynchronousSearchPersistenceService(Client client, ClusterService clusterService, ThreadPool threadPool) {
        this.client = client;
        this.clusterService = clusterService;
        this.threadPool = threadPool;
    }

    /**
     * Creates asynchronous search response as document in index. Creates index if necessary, before creating document. Retries response
     * creation on failure with exponential backoff
     *
     * @param id               the asynchronous search id which also is used as document id for index
     * @param persistenceModel the dto containing asynchronous search response fields
     * @param listener         actionListener to invoke with indexResponse
     */
    public void storeResponse(String id, AsynchronousSearchPersistenceModel persistenceModel, ActionListener<IndexResponse> listener) {
        if (indexExists()) {
            doStoreResult(id, persistenceModel, listener);
        } else {
            createIndexAndDoStoreResult(id, persistenceModel, listener);
        }
    }

    /**
     * Fetches and de-serializes the asynchronous search response from index.
     *
     * @param id       asynchronous search id
     * @param user     current user
     * @param listener invoked once get request completes. Throws ResourceNotFoundException if index doesn't exist.
     */
    @SuppressWarnings("unchecked")
    public void getResponse(String id, User user, ActionListener<AsynchronousSearchPersistenceModel> listener) {
        if (indexExists() == false) {
            listener.onFailure(new ResourceNotFoundException(id));
            return;
        }
        // Must stay realtime to see a response stored a moment ago. The security plugin keeps a plugin subject's GET
        // realtime when it names only that plugin's own system indices and none of them is a protected index.
        GetRequest request = new GetRequest(ASYNC_SEARCH_RESPONSE_INDEX, id);
        client.get(request, ActionListener.wrap(getResponse -> {
            if (getResponse.isExists()) {
                Map<String, Object> source = getResponse.getSource();
                AsynchronousSearchPersistenceModel asynchronousSearchPersistenceModel = new AsynchronousSearchPersistenceModel(
                    (long) source.get(START_TIME_MILLIS),
                    (long) source.get(EXPIRATION_TIME_MILLIS),
                    source.containsKey(RESPONSE) ? (String) source.get(RESPONSE) : null,
                    source.containsKey(ERROR) ? (String) source.get(ERROR) : null,
                    parseUser((Map<String, Object>) source.get(USER))
                );
                if (isUserValid(user, asynchronousSearchPersistenceModel.getUser())) {
                    listener.onResponse(asynchronousSearchPersistenceModel);
                } else {
                    logger.debug("Invalid user requesting GET persisted context for asynchronous search [{}]", id);
                    listener.onFailure(
                        new OpenSearchSecurityException(
                            "User doesn't have necessary roles to access the asynchronous search [" + id + "]",
                            RestStatus.FORBIDDEN
                        )
                    );
                }
            } else {
                listener.onFailure(new ResourceNotFoundException(id));
            }
        }, exception -> {
            logger.error(() -> new ParameterizedMessage("Failed to get response for asynchronous search [{}]", id), exception);
            final Throwable cause = ExceptionsHelper.unwrapCause(exception);
            listener.onFailure(cause instanceof Exception ? (Exception) cause : new NotSerializableExceptionWrapper(cause));
        }));
    }

    /**
     * This method should be safe to call even if there isn't a prior document that exists. If the doc was actually deleted, the listener
     * returns true
     *
     * @param id       asynchronous search id
     * @param user     current user
     * @param listener invoked once delete document request completes.
     */
    @SuppressWarnings("unchecked")
    public void deleteResponse(String id, User user, ActionListener<Boolean> listener) {
        if (indexExists() == false) {
            logger.debug("Async search index [{}] doesn't exists", ASYNC_SEARCH_RESPONSE_INDEX);
            listener.onFailure(new ResourceNotFoundException(id));
            return;
        }
        Consumer<Exception> onFailure = e -> {
            final Throwable cause = ExceptionsHelper.unwrapCause(e);
            if (cause instanceof DocumentMissingException) {
                logger.debug(() -> new ParameterizedMessage("Async search response doc already deleted {}", id), e);
                listener.onFailure(new ResourceNotFoundException(id));
            } else {
                logger.debug(() -> new ParameterizedMessage("Failed to delete asynchronous search for id {}", id), e);
                listener.onFailure(cause instanceof Exception ? (Exception) cause : new NotSerializableExceptionWrapper(cause));
            }
        };
        if (user == null) {
            client.delete(new DeleteRequest(ASYNC_SEARCH_RESPONSE_INDEX, id), ActionListener.wrap(deleteResponse -> {
                if (deleteResponse.getResult() == DocWriteResponse.Result.DELETED) {
                    logger.debug("Delete asynchronous search {} successful. Returned result {}", id, deleteResponse.getResult());
                    listener.onResponse(true);
                } else {
                    logger.debug("Delete asynchronous search {} unsuccessful. Returned result {}", id, deleteResponse.getResult());
                    listener.onFailure(new ResourceNotFoundException(id));
                }
            }, onFailure));
        } else {
            deleteIfUserValid(id, user, DELETE_RETRIES_ON_CONFLICT, listener, onFailure);
        }
    }

    /**
     * Reads the document, checks access in Java and deletes only the version that was checked, so no script engine is
     * needed. A version conflict (the result was changed, for example by a concurrent keep-alive, between the read and the
     * delete) re-reads and re-checks, up to {@code retriesLeft} times; if the result is gone by then the caller gets a 404.
     */
    @SuppressWarnings("unchecked")
    private void deleteIfUserValid(String id, User user, int retriesLeft, ActionListener<Boolean> listener, Consumer<Exception> onFailure) {
        client.get(primaryGet(id), ActionListener.wrap(getResponse -> {
            if (getResponse.isExists() == false) {
                listener.onFailure(new ResourceNotFoundException(id));
                return;
            }
            if (isUserValid(user, parseUser((Map<String, Object>) getResponse.getSource().get(USER))) == false) {
                listener.onFailure(
                    new OpenSearchSecurityException(
                        "User doesn't have necessary roles to access the asynchronous search with id " + id,
                        RestStatus.FORBIDDEN
                    )
                );
                return;
            }
            DeleteRequest deleteRequest = new DeleteRequest(ASYNC_SEARCH_RESPONSE_INDEX, id).setIfSeqNo(getResponse.getSeqNo())
                .setIfPrimaryTerm(getResponse.getPrimaryTerm());
            client.delete(deleteRequest, ActionListener.wrap(deleteResponse -> {
                if (deleteResponse.getResult() == DocWriteResponse.Result.DELETED) {
                    listener.onResponse(true);
                } else {
                    listener.onFailure(new ResourceNotFoundException(id));
                }
            }, e -> {
                if (retriesLeft > 0 && ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                    deleteIfUserValid(id, user, retriesLeft - 1, listener, onFailure);
                } else {
                    onFailure.accept(e);
                }
            }));
        }, onFailure));
    }

    /**
     * Updates the expiration time field in index
     *
     * @param id                   asynchronous search id
     * @param expirationTimeMillis the new expiration time
     * @param user                 current user
     * @param listener             listener invoked with the response on completion of update request
     */
    public void updateExpirationTime(
        String id,
        long expirationTimeMillis,
        User user,
        ActionListener<AsynchronousSearchPersistenceModel> listener
    ) {
        if (indexExists() == false) {
            listener.onFailure(new ResourceNotFoundException(id));
            return;
        }
        if (user == null) {
            UpdateRequest updateRequest = new UpdateRequest(ASYNC_SEARCH_RESPONSE_INDEX, id);
            updateRequest.retryOnConflict(UPDATE_RETRY_ON_CONFLICT);
            Map<String, Object> source = new HashMap<>();
            source.put(EXPIRATION_TIME_MILLIS, expirationTimeMillis);
            updateRequest.doc(source, XContentType.JSON);
            updateRequest.fetchSource(FetchSourceContext.FETCH_SOURCE);
            client.update(
                updateRequest,
                ActionListener.wrap(
                    updateResponse -> onExpirationTimeUpdated(id, expirationTimeMillis, updateResponse, listener),
                    exception -> onExpirationTimeUpdateFailure(id, exception, listener)
                )
            );
        } else {
            updateExpirationTimeIfUserValid(id, expirationTimeMillis, user, UPDATE_RETRY_ON_CONFLICT, listener);
        }
    }

    /**
     * Reads the document, checks access in Java and writes the new expiration time only to the version that was checked.
     * A version conflict re-reads and re-checks, up to {@code retriesLeft} times, which is what the update API's
     * retry_on_conflict did for the scripted update this replaces.
     */
    @SuppressWarnings("unchecked")
    private void updateExpirationTimeIfUserValid(
        String id,
        long expirationTimeMillis,
        User user,
        int retriesLeft,
        ActionListener<AsynchronousSearchPersistenceModel> listener
    ) {
        client.get(primaryGet(id), ActionListener.wrap(getResponse -> {
            if (getResponse.isExists() == false) {
                listener.onFailure(new ResourceNotFoundException(id));
                return;
            }
            if (isUserValid(user, parseUser((Map<String, Object>) getResponse.getSource().get(USER))) == false) {
                listener.onFailure(
                    new OpenSearchSecurityException(
                        "User doesn't have necessary roles to access the asynchronous search with id " + id,
                        RestStatus.FORBIDDEN
                    )
                );
                return;
            }
            UpdateRequest updateRequest = new UpdateRequest(ASYNC_SEARCH_RESPONSE_INDEX, id);
            updateRequest.setIfSeqNo(getResponse.getSeqNo());
            updateRequest.setIfPrimaryTerm(getResponse.getPrimaryTerm());
            Map<String, Object> source = new HashMap<>();
            source.put(EXPIRATION_TIME_MILLIS, expirationTimeMillis);
            updateRequest.doc(source, XContentType.JSON);
            // the script always wrote the document, even when the expiration time was unchanged
            updateRequest.detectNoop(false);
            updateRequest.fetchSource(FetchSourceContext.FETCH_SOURCE);
            client.update(
                updateRequest,
                ActionListener.wrap(updateResponse -> onExpirationTimeUpdated(id, expirationTimeMillis, updateResponse, listener), e -> {
                    if (retriesLeft > 0 && ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                        logger.debug("Version conflict updating expiration time for asynchronous search [{}], retrying", id);
                        updateExpirationTimeIfUserValid(id, expirationTimeMillis, user, retriesLeft - 1, listener);
                    } else {
                        onExpirationTimeUpdateFailure(id, e, listener);
                    }
                })
            );
        }, exception -> onExpirationTimeUpdateFailure(id, exception, listener)));
    }

    @SuppressWarnings("unchecked")
    private void onExpirationTimeUpdated(
        String id,
        long expirationTimeMillis,
        UpdateResponse updateResponse,
        ActionListener<AsynchronousSearchPersistenceModel> listener
    ) throws IOException {
        switch (updateResponse.getResult()) {
            case NOOP:
            case UPDATED:
                Map<String, Object> updatedSource = updateResponse.getGetResult().getSource();
                listener.onResponse(
                    new AsynchronousSearchPersistenceModel(
                        (long) updatedSource.get(START_TIME_MILLIS),
                        (long) updatedSource.get(EXPIRATION_TIME_MILLIS),
                        (String) updatedSource.get(RESPONSE),
                        (String) updatedSource.get(ERROR),
                        parseUser((Map<String, Object>) updatedSource.get(USER))
                    )
                );
                break;
            case NOT_FOUND:
            case DELETED:
                logger.debug(
                    "Update Result [{}] for id [{}], expiration time requested, [{}]",
                    updateResponse.getResult(),
                    id,
                    expirationTimeMillis
                );
                listener.onFailure(new ResourceNotFoundException(id));
                break;
        }
    }

    private void onExpirationTimeUpdateFailure(
        String id,
        Exception exception,
        ActionListener<AsynchronousSearchPersistenceModel> listener
    ) {
        final Throwable cause = ExceptionsHelper.unwrapCause(exception);
        if (cause instanceof DocumentMissingException) {
            listener.onFailure(new ResourceNotFoundException(id));
        } else {
            logger.error(
                () -> new ParameterizedMessage("Exception occurred updating expiration time for asynchronous search [{}]", id),
                exception
            );
            listener.onFailure(cause instanceof Exception ? (Exception) cause : new NotSerializableExceptionWrapper(cause));
        }
    }

    /**
     * A GET on the primary, where the update API used to read the document it checked. It's realtime, and also asks for
     * a refresh: the security plugin can turn GETs on system indices into non-realtime reads, and the refresh makes a
     * result stored a moment ago visible in that case too (a realtime GET ignores the refresh flag).
     */
    private static GetRequest primaryGet(String id) {
        return new GetRequest(ASYNC_SEARCH_RESPONSE_INDEX, id).preference(Preference.PRIMARY.type()).realtime(true).refresh(true);
    }

    /**
     * Deletes all responses past a given expiration time
     *
     * @param listener               invoked once delete by query request completes
     * @param expirationTimeInMillis the expiration time
     */
    public void deleteExpiredResponses(ActionListener<AcknowledgedResponse> listener, long expirationTimeInMillis) {
        if (indexExists() == false) {
            logger.debug("Async search index not yet created! Nothing to delete.");
            listener.onResponse(new AcknowledgedResponse(true));
        } else {
            DeleteByQueryRequest request = new DeleteByQueryRequest(ASYNC_SEARCH_RESPONSE_INDEX).setQuery(
                QueryBuilders.rangeQuery(EXPIRATION_TIME_MILLIS).lte(expirationTimeInMillis)
            );
            client.execute(DeleteByQueryAction.INSTANCE, request, ActionListener.wrap(deleteResponse -> {
                if ((deleteResponse.getBulkFailures() != null && deleteResponse.getBulkFailures().size() > 0)
                    || (deleteResponse.getSearchFailures() != null && deleteResponse.getSearchFailures().size() > 0)) {
                    logger.error(
                        "Failed to delete expired asynchronous search responses with bulk failures[{}] / search " + "failures [{}]",
                        deleteResponse.getBulkFailures(),
                        deleteResponse.getSearchFailures()
                    );
                    listener.onResponse(new AcknowledgedResponse(false));

                } else {
                    logger.debug("Successfully deleted expired responses");
                    listener.onResponse(new AcknowledgedResponse(true));
                }
            }, (e) -> {
                logger.error(
                    () -> new ParameterizedMessage("Failed to delete expired response for expiration time {}", expirationTimeInMillis),
                    e
                );
                final Throwable cause = ExceptionsHelper.unwrapCause(e);
                listener.onFailure(cause instanceof Exception ? (Exception) cause : new NotSerializableExceptionWrapper(cause));
            }));
        }
    }

    private void createIndexAndDoStoreResult(
        String id,
        AsynchronousSearchPersistenceModel persistenceModel,
        ActionListener<IndexResponse> listener
    ) {
        client.admin()
            .indices()
            .prepareCreate(ASYNC_SEARCH_RESPONSE_INDEX)
            .setMapping(mapping())
            .setSettings(indexSettings())
            .execute(ActionListener.wrap(createIndexResponse -> doStoreResult(id, persistenceModel, listener), exception -> {
                if (ExceptionsHelper.unwrapCause(exception) instanceof ResourceAlreadyExistsException) {
                    try {
                        doStoreResult(id, persistenceModel, listener);
                    } catch (Exception inner) {
                        inner.addSuppressed(exception);
                        listener.onFailure(inner);
                    }
                } else {
                    listener.onFailure(exception);
                }
            }));
    }

    private void doStoreResult(String id, AsynchronousSearchPersistenceModel model, ActionListener<IndexResponse> listener) {
        Map<String, Object> source = new HashMap<>();
        source.put(RESPONSE, model.getResponse());
        source.put(ERROR, model.getError());
        source.put(EXPIRATION_TIME_MILLIS, model.getExpirationTimeMillis());
        source.put(START_TIME_MILLIS, model.getStartTimeMillis());
        source.put(USER, model.getUser());
        IndexRequestBuilder indexRequestBuilder = client.prepareIndex(ASYNC_SEARCH_RESPONSE_INDEX)
            .setId(id)
            .setSource(source, XContentType.JSON);
        doStoreResult(STORE_BACKOFF_POLICY.iterator(), indexRequestBuilder, listener);
    }

    private void doStoreResult(
        Iterator<TimeValue> backoff,
        IndexRequestBuilder indexRequestBuilder,
        ActionListener<IndexResponse> listener
    ) {
        indexRequestBuilder.execute(new ActionListener<IndexResponse>() {
            @Override
            public void onResponse(IndexResponse indexResponse) {
                listener.onResponse(indexResponse);
            }

            @Override
            public void onFailure(Exception e) {
                final Throwable cause = ExceptionsHelper.unwrapCause(e);
                if ((cause instanceof OpenSearchRejectedExecutionException) && backoff.hasNext()) {
                    TimeValue wait = backoff.next();
                    logger.warn(
                        () -> new ParameterizedMessage(
                            "failed to store asynchronous search response [{}], retrying in [{}]",
                            indexRequestBuilder.request().id(),
                            wait
                        ),
                        e
                    );
                    threadPool.schedule(() -> doStoreResult(backoff, indexRequestBuilder, listener), wait, ThreadPool.Names.SAME);
                } else {
                    logger.error(
                        () -> new ParameterizedMessage(
                            "failed to store asynchronous search response [{}], not retrying",
                            indexRequestBuilder.request().id()
                        ),
                        e
                    );
                    listener.onFailure(e);
                }
            }
        });
    }

    private Settings indexSettings() {
        return Settings.builder()
            .put(IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 5)
            .put(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING.getKey(), "0-1")
            .put(IndexMetadata.SETTING_PRIORITY, Integer.MAX_VALUE)
            .put(IndexMetadata.SETTING_INDEX_HIDDEN, true)
            .put(SETTING_INDEX_CODEC, BEST_COMPRESSION_CODEC)
            .build();
    }

    private XContentBuilder mapping() {
        try {
            XContentBuilder builder = MediaTypeRegistry.contentBuilder(XContentType.JSON);
            builder.startObject()
                .startObject("properties")
                .startObject(START_TIME_MILLIS)
                .field("type", "date")
                .field("format", "epoch_millis")
                .endObject()
                .startObject(EXPIRATION_TIME_MILLIS)
                .field("type", "date")
                .field("format", "epoch_millis")
                .endObject()
                .startObject(RESPONSE)
                .field("type", "binary")
                .endObject()
                .startObject(ERROR)
                .field("type", "binary")
                .endObject()
                .endObject()
                .endObject();
            return builder;
        } catch (IOException e) {
            throw new IllegalArgumentException("Async search persistence mapping cannot be read correctly.", e);
        }
    }

    private boolean indexExists() {
        return clusterService.state().routingTable().hasIndex(ASYNC_SEARCH_RESPONSE_INDEX);
    }
}
