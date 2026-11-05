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
package org.apache.asterix.app.message;

import org.apache.asterix.app.function.sampleschema.SampleSchemaUtil;
import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.messaging.CcIdentifiedMessage;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.common.utils.Partitions;
import org.apache.asterix.messaging.NCMessageBroker;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.data.std.util.SerializableArrayBackedValueStorage;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.hyracks.storage.am.common.api.IIndexDataflowHelper;
import org.apache.hyracks.storage.am.common.dataflow.IndexDataflowHelperFactory;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import it.unimi.dsi.fastutil.ints.IntIterator;

/**
 * Asks one node for the row schema of the ANALYZE sample held by its partitions.
 */
public class SampleSchemaRequestMessage extends CcIdentifiedMessage implements INcAddressedMessage {

    private static final Logger LOGGER = LogManager.getLogger();
    private static final long serialVersionUID = 1L;
    private final long reqId;
    private final IFileSplitProvider splitProvider;
    private final IBinaryComparatorFactory[] comparatorFactories;
    private final int numPrimaryKeys;
    private final ARecordType itemType;

    /**
     * @param splitProvider       the sample index's splits
     * @param comparatorFactories the sample index's key comparators
     */
    public SampleSchemaRequestMessage(long reqId, IFileSplitProvider splitProvider,
            IBinaryComparatorFactory[] comparatorFactories, int numPrimaryKeys, ARecordType itemType) {
        this.reqId = reqId;
        this.splitProvider = splitProvider;
        this.comparatorFactories = comparatorFactories;
        this.numPrimaryKeys = numPrimaryKeys;
        this.itemType = itemType;
    }

    @Override
    public void handle(INcApplicationContext appCtx) throws HyracksDataException {
        SampleSchemaResponseMessage response;
        try {
            response = new SampleSchemaResponseMessage(reqId, inferSchema(appCtx), null);
        } catch (Exception e) {
            LOGGER.info("failed to infer the sample schema", e);
            response = new SampleSchemaResponseMessage(reqId, null, e);
        }
        NCMessageBroker messageBroker = (NCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        try {
            messageBroker.sendMessageToPrimaryCC(response);
        } catch (Exception e) {
            LOGGER.info("failed to send the sample schema to cc", e);
            throw HyracksDataException.create(e);
        }
    }

    /**
     * @return this node's sample schema, or null if the node holds no partition of the dataset
     */
    private SerializableArrayBackedValueStorage inferSchema(INcApplicationContext appCtx) throws HyracksDataException {
        Partitions nodePartitions =
                appCtx.getMetadataProperties().getNodePartitions(appCtx.getServiceContext().getNodeId());
        if (nodePartitions.size() == 0) {
            return null;
        }
        IndexDataflowHelperFactory helperFactory =
                new IndexDataflowHelperFactory(appCtx.getStorageComponentProvider().getStorageManager(), splitProvider);
        IIndexDataflowHelper[] helpers = new IIndexDataflowHelper[nodePartitions.size()];
        IntIterator partitions = nodePartitions.iterator();
        for (int i = 0; i < helpers.length; i++) {
            helpers[i] = helperFactory.create(appCtx.getServiceContext(), partitions.nextInt());
        }
        RowMetadata rowMetadata = SampleSchemaUtil.inferLocal(helpers, comparatorFactories, numPrimaryKeys, itemType);
        return copyOf(rowMetadata);
    }

    static SerializableArrayBackedValueStorage copyOf(RowMetadata rowMetadata) throws HyracksDataException {
        ArrayBackedValueStorage copy = new ArrayBackedValueStorage();
        copy.append(rowMetadata.serializeRowMetadata());
        return new SerializableArrayBackedValueStorage(copy);
    }

    @Override
    public boolean isWhispered() {
        return true;
    }
}
