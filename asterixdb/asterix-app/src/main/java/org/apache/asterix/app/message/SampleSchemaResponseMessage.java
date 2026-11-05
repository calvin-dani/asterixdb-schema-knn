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

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.messaging.api.ICCMessageBroker;
import org.apache.asterix.common.messaging.api.ICCMessageBroker.ResponseState;
import org.apache.asterix.common.messaging.api.ICcAddressedMessage;
import org.apache.asterix.common.messaging.api.INcResponse;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.RowSchemaTransformer;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.util.SerializableArrayBackedValueStorage;

/**
 * One node's sample schema; responses are merged as they arrive.
 */
public class SampleSchemaResponseMessage implements ICcAddressedMessage, INcResponse {

    private static final long serialVersionUID = 1L;
    private final long reqId;
    // Null when the node holds no partition of the dataset
    private final SerializableArrayBackedValueStorage serializedRowMetadata;
    private final Throwable failure;

    public SampleSchemaResponseMessage(long reqId, SerializableArrayBackedValueStorage rowMetadata, Throwable failure) {
        this.reqId = reqId;
        this.serializedRowMetadata = rowMetadata;
        this.failure = failure;
    }

    @Override
    public void handle(ICcApplicationContext appCtx) {
        ICCMessageBroker broker = (ICCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        broker.respond(reqId, this);
    }

    @Override
    public void setResult(MutablePair<ResponseState, Object> result) {
        if (failure != null) {
            result.setLeft(ResponseState.FAILURE);
            result.setRight(failure);
            return;
        }
        if (result.getKey() == ResponseState.UNINITIALIZED) {
            result.setLeft(ResponseState.SUCCESS);
            result.setRight(serializedRowMetadata);
            return;
        }
        if (result.getKey() != ResponseState.SUCCESS || serializedRowMetadata == null) {
            return;
        }
        SerializableArrayBackedValueStorage current = (SerializableArrayBackedValueStorage) result.getRight();
        if (current == null) {
            result.setRight(serializedRowMetadata);
            return;
        }
        try {
            result.setRight(merge(current, serializedRowMetadata));
        } catch (HyracksDataException e) {
            result.setLeft(ResponseState.FAILURE);
            result.setRight(e);
        }
    }

    /**
     * Merges serialized row schemas the way the global step of the schema aggregate does.
     */
    public static RowMetadata mergeAll(SerializableArrayBackedValueStorage... schemas) throws HyracksDataException {
        RowMetadata merged = new RowMetadata();
        RowSchemaTransformer transformer = new RowSchemaTransformer(merged, merged.getRoot());
        for (SerializableArrayBackedValueStorage schema : schemas) {
            transformer.transform(schema.getStorage());
        }
        return merged;
    }

    private static SerializableArrayBackedValueStorage merge(SerializableArrayBackedValueStorage target,
            SerializableArrayBackedValueStorage toMerge) throws HyracksDataException {
        return SampleSchemaRequestMessage.copyOf(mergeAll(target, toMerge));
    }

    @Override
    public boolean isWhispered() {
        return true;
    }
}
