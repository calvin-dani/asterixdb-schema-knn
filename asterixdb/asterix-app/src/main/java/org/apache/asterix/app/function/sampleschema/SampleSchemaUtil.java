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
package org.apache.asterix.app.function.sampleschema;

import org.apache.asterix.om.lazy.TypedRecordLazyVisitablePointable;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.RowTransformer;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.CleanupUtils;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.btree.impls.RangePredicate;
import org.apache.hyracks.storage.am.common.api.IIndexDataflowHelper;
import org.apache.hyracks.storage.am.common.impls.NoOpIndexAccessParameters;
import org.apache.hyracks.storage.am.common.util.ResourceReleaseUtils;
import org.apache.hyracks.storage.common.IIndexAccessor;
import org.apache.hyracks.storage.common.IIndexCursor;
import org.apache.hyracks.storage.common.MultiComparator;

public final class SampleSchemaUtil {
    private SampleSchemaUtil() {
    }

    /**
     * Infers the row schema of the sample records held by the given sample-index partitions, seeded with the
     * dataset's declared type so its non-optional fields are required. Opens and closes the helpers.
     */
    public static RowMetadata inferLocal(IIndexDataflowHelper[] indexDataflowHelpers,
            IBinaryComparatorFactory[] comparatorFactories, int numPrimaryKeys, ARecordType itemType)
            throws HyracksDataException {
        IIndexAccessor[] accessors = new IIndexAccessor[indexDataflowHelpers.length];
        IIndexCursor[] searchCursors = new IIndexCursor[indexDataflowHelpers.length];
        RowMetadata rowMetadata = new RowMetadata();
        RowTransformer transformer = new RowTransformer(rowMetadata, rowMetadata.getRoot());
        transformer.transform(itemType, false);
        TypedRecordLazyVisitablePointable pointable = new TypedRecordLazyVisitablePointable(itemType);
        MultiComparator searchMultiComparator = MultiComparator.create(comparatorFactories);
        RangePredicate rangePredicate =
                new RangePredicate(null, null, true, true, searchMultiComparator, searchMultiComparator, null, null);
        Throwable failure = null;
        try {
            for (int i = 0; i < indexDataflowHelpers.length; i++) {
                indexDataflowHelpers[i].open();
                accessors[i] =
                        indexDataflowHelpers[i].getIndexInstance().createAccessor(NoOpIndexAccessParameters.INSTANCE);
                searchCursors[i] = accessors[i].createSearchCursor(false);
                accessors[i].search(searchCursors[i], rangePredicate);
            }
            for (IIndexCursor searchCursor : searchCursors) {
                while (searchCursor.hasNext()) {
                    searchCursor.next();
                    ITupleReference tuple = searchCursor.getTuple();
                    pointable.set(tuple.getFieldData(numPrimaryKeys), tuple.getFieldStart(numPrimaryKeys),
                            tuple.getFieldLength(numPrimaryKeys));
                    transformer.transform(pointable);
                }
            }
        } catch (Throwable th) {
            failure = th;
        } finally {
            for (int i = 0; i < indexDataflowHelpers.length; i++) {
                if (searchCursors[i] != null) {
                    failure = ResourceReleaseUtils.close(searchCursors[i], failure);
                    failure = CleanupUtils.destroy(failure, searchCursors[i], accessors[i]);
                }
                failure = ResourceReleaseUtils.close(indexDataflowHelpers[i], failure);
            }
        }
        if (failure != null) {
            throw HyracksDataException.create(failure);
        }
        return rowMetadata;
    }
}
