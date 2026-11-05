/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.utils;

import static org.apache.asterix.common.api.IClusterManagementWork.ClusterState.ACTIVE;
import static org.apache.asterix.common.api.IClusterManagementWork.ClusterState.REBALANCE_REQUIRED;
import static org.apache.asterix.common.exceptions.ErrorCode.REJECT_BAD_CLUSTER_STATE;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.apache.asterix.app.message.SampleSchemaRequestMessage;
import org.apache.asterix.app.message.SchemaRequestMessage;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNestedNode;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.apache.asterix.column.util.RunLengthIntArray;
import org.apache.asterix.column.util.SchemaNullability;
import org.apache.asterix.column.values.writer.ColumnValuesWriterFactory;
import org.apache.asterix.common.api.IClusterManagementWork;
import org.apache.asterix.common.api.IMetadataLockManager;
import org.apache.asterix.common.config.DatasetConfig;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.asterix.common.metadata.MetadataUtil;
import org.apache.asterix.messaging.CCMessageBroker;
import org.apache.asterix.metadata.MetadataManager;
import org.apache.asterix.metadata.MetadataTransactionContext;
import org.apache.asterix.metadata.declared.MetadataProvider;
import org.apache.asterix.metadata.entities.Dataset;
import org.apache.asterix.om.dictionary.AbstractFieldNamesDictionary;
import org.apache.asterix.om.dictionary.IFieldNamesDictionary;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.primitive.IntegerPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.data.std.util.SerializableArrayBackedValueStorage;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.hyracks.storage.am.lsm.btree.column.api.IColumnWriteMultiPageOp;

public class SchemaUtil {
    public static final String CURRENT_SCHEMA = "current-schema";

    // Offset of the field-names pointer in the serialized column metadata header (see FlushColumnMetadata)
    private static final int FIELD_NAMES_POINTER = Integer.BYTES;
    /*
     * Leads the message form of a schema (see serializeForMessage). Negative, so it can never be the first word of
     * persisted column metadata, which starts with non-negative offsets.
     */
    private static final int MESSAGE_FORM_MAGIC = 0xCAFE4E55;
    private static final int MESSAGE_FORM_HEADER = 2 * Integer.BYTES;
    private static final long SCHEMA_REQUEST_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(60);

    private SchemaUtil() {
    }

    /**
     * Collects the schema of a columnar dataset from every node and merges it.
     *
     * @return the merged column metadata, serialized
     * @throws RuntimeDataException with {@link ErrorCode#NO_FLUSHED_SCHEMA} if no node has flushed any data
     */
    public static SerializableArrayBackedValueStorage getDatasetInfo(ICcApplicationContext appCtx, String database,
            DataverseName dataverse, String collection, IFileSplitProvider splitProvider) throws Exception {
        return requestFromAllNodes(appCtx, database, dataverse, collection, (metadataProvider, dataset, reqId) -> {
            ensureColumnar(dataset);
            return new SchemaRequestMessage(reqId, dataset, splitProvider);
        }, () -> new RuntimeDataException(ErrorCode.NO_FLUSHED_SCHEMA, collection));
    }

    /**
     * Infers the schema of a dataset's ANALYZE sample on every node and merges it. Each partition holds only its
     * share of the sample, so reading fewer than all nodes would infer from part of it.
     *
     * @return the merged row schema, serialized as by {@link RowMetadata#serializeRowMetadata()}
     * @throws CompilationException with {@link ErrorCode#NO_SAMPLE_INDEX} if the dataset has no sample
     */
    public static SerializableArrayBackedValueStorage getSampleSchema(ICcApplicationContext appCtx, String database,
            DataverseName dataverse, String collection, IFileSplitProvider splitProvider,
            IBinaryComparatorFactory[] comparatorFactories, int numPrimaryKeys, ARecordType itemType) throws Exception {
        return requestFromAllNodes(appCtx, database, dataverse, collection, (metadataProvider, dataset, reqId) -> {
            // The sample may have been dropped since the query was compiled
            if (metadataProvider.findSampleIndex(dataset.getDatabaseName(), dataset.getDataverseName(),
                    dataset.getDatasetName()) == null) {
                throw new CompilationException(ErrorCode.NO_SAMPLE_INDEX, collection);
            }
            return new SampleSchemaRequestMessage(reqId, splitProvider, comparatorFactories, numPrimaryKeys, itemType);
        }, () -> new CompilationException(ErrorCode.NO_SAMPLE_INDEX, collection));
    }

    @FunctionalInterface
    private interface INodeRequestFactory {
        INcAddressedMessage create(MetadataProvider metadataProvider, Dataset dataset, long reqId) throws Exception;
    }

    /**
     * Sends one request to every participant node while holding read locks on the dataset, and returns the
     * responses as merged by the response message.
     *
     * @param noResult the failure to raise when no node returned anything
     */
    private static SerializableArrayBackedValueStorage requestFromAllNodes(ICcApplicationContext appCtx,
            String database, DataverseName dataverse, String collection, INodeRequestFactory requestFactory,
            Supplier<Exception> noResult) throws Exception {
        IClusterManagementWork.ClusterState state = appCtx.getClusterStateManager().getState();
        if (!(state == ACTIVE || state == REBALANCE_REQUIRED)) {
            throw new RuntimeDataException(REJECT_BAD_CLUSTER_STATE, state);
        }

        if (!appCtx.getNamespaceResolver().isUsingDatabase()) {
            database = MetadataConstants.DEFAULT_DATABASE;
        }

        IMetadataLockManager lockManager = appCtx.getMetadataLockManager();
        MetadataProvider metadataProvider = MetadataProvider.createWithDefaultNamespace(appCtx);
        MetadataTransactionContext mdTxnCtx = MetadataManager.INSTANCE.beginTransaction();
        metadataProvider.setMetadataTxnContext(mdTxnCtx);
        try {
            lockManager.acquireDatabaseReadLock(metadataProvider.getLocks(), database);
            lockManager.acquireDataverseReadLock(metadataProvider.getLocks(), database, dataverse);
            lockManager.acquireDatasetReadLock(metadataProvider.getLocks(), database, dataverse, collection);
            Dataset dataset = metadataProvider.findDataset(database, dataverse, collection);
            if (dataset == null) {
                throw new CompilationException(ErrorCode.UNKNOWN_DATASET_IN_DATAVERSE, collection,
                        MetadataUtil.dataverseName(database, dataverse, metadataProvider.isUsingDatabase()));
            }

            List<String> ncs = new ArrayList<>(appCtx.getClusterStateManager().getParticipantNodes());
            CCMessageBroker messageBroker = (CCMessageBroker) appCtx.getServiceContext().getMessageBroker();
            long reqId = messageBroker.newRequestId();
            List<INcAddressedMessage> requests = new ArrayList<>();
            for (int i = 0; i < ncs.size(); i++) {
                requests.add(requestFactory.create(metadataProvider, dataset, reqId));
            }
            SerializableArrayBackedValueStorage merged = (SerializableArrayBackedValueStorage) messageBroker
                    .sendSyncRequestToNCs(reqId, ncs, requests, SCHEMA_REQUEST_TIMEOUT_MILLIS, true);
            if (merged == null) {
                throw noResult.get();
            }
            return merged;
        } finally {
            InvokeUtil.tryWithCleanups(() -> MetadataManager.INSTANCE.commitTransaction(mdTxnCtx),
                    () -> metadataProvider.getLocks().unlock());
        }
    }

    public static void ensureColumnar(Dataset dataset) throws CompilationException {
        if (dataset.getDatasetType() != DatasetConfig.DatasetType.INTERNAL
                || dataset.getDatasetFormatInfo().getFormat() != DatasetConfig.DatasetFormat.COLUMN) {
            throw new CompilationException(ErrorCode.COLUMN_FORMAT_REQUIRED, CURRENT_SCHEMA, dataset.getDatasetName());
        }
    }

    /**
     * Rebuilds a standalone {@link FlushColumnMetadata} from serialized column metadata. The result shares no state
     * with any index, so it can be merged into freely.
     */
    public static FlushColumnMetadata deserializeColumnMetadata(IValueReference serialized)
            throws HyracksDataException {
        byte[] bytes = serialized.getByteArray();
        int start = serialized.getStartOffset();
        if (serialized.getLength() < MESSAGE_FORM_HEADER
                || IntegerPointable.getInteger(bytes, start) != MESSAGE_FORM_MAGIC) {
            return deserializeStoredColumnMetadata(serialized);
        }
        int schemaLength = IntegerPointable.getInteger(bytes, start + Integer.BYTES);
        int schemaStart = start + MESSAGE_FORM_HEADER;
        int nullabilityStart = schemaStart + schemaLength;
        VoidPointable schema = new VoidPointable();
        schema.set(bytes, schemaStart, schemaLength);
        FlushColumnMetadata metadata = deserializeStoredColumnMetadata(schema);
        VoidPointable nullability = new VoidPointable();
        nullability.set(bytes, nullabilityStart, serialized.getLength() - (nullabilityStart - start));
        SchemaNullability.apply(metadata.getRoot(), nullability);
        return metadata;
    }

    /**
     * Serializes a schema to be passed between nodes: the stored column metadata followed by its nullability, which
     * the stored form does not hold. Read back by {@link #deserializeColumnMetadata}; never persisted.
     */
    public static SerializableArrayBackedValueStorage serializeForMessage(FlushColumnMetadata metadata)
            throws HyracksDataException {
        IValueReference schema = metadata.serializeColumnsMetadata();
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        DataOutput output = storage.getDataOutput();
        try {
            output.writeInt(MESSAGE_FORM_MAGIC);
            output.writeInt(schema.getLength());
            output.write(schema.getByteArray(), schema.getStartOffset(), schema.getLength());
            SchemaNullability.write(metadata.getRoot(), output);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        return new SerializableArrayBackedValueStorage(storage);
    }

    private static FlushColumnMetadata deserializeStoredColumnMetadata(IValueReference serialized)
            throws HyracksDataException {
        byte[] bytes = serialized.getByteArray();
        int start = serialized.getStartOffset();
        int fieldNamesStart = start + IntegerPointable.getInteger(bytes, start + FIELD_NAMES_POINTER);
        int length = serialized.getLength() - (fieldNamesStart - start);
        DataInput input = new DataInputStream(new ByteArrayInputStream(bytes, fieldNamesStart, length));
        try {
            IFieldNamesDictionary fieldNamesDictionary = AbstractFieldNamesDictionary.deserialize(input);
            Map<AbstractSchemaNestedNode, RunLengthIntArray> definitionLevels = new HashMap<>();
            ObjectSchemaNode root = (ObjectSchemaNode) AbstractSchemaNode.deserialize(input, definitionLevels);
            Mutable<IColumnWriteMultiPageOp> multiPageOpRef = new MutableObject<>();
            return new FlushColumnMetadata(multiPageOpRef, root, definitionLevels, fieldNamesDictionary,
                    new ColumnValuesWriterFactory(multiPageOpRef));
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }
}
