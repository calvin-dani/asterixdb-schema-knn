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
package org.apache.asterix.column.util;

import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.data.std.util.ByteArrayAccessibleInputStream;

/**
 * Nullability of a column schema, kept apart from the schema's own serialized form so that form (and every
 * component already on disk) is unchanged. A node is identified by its position in a pre-order walk of the tree;
 * the flags must therefore be read back against the same tree they were written from, e.g. the schema stored in
 * the same component.
 * <p>
 * Layout: {@code int count, int[count] preOrderIndexes}. An absent entry means no node is known to be nullable.
 */
public final class SchemaNullability {
    private SchemaNullability() {
    }

    public static IValueReference serialize(ObjectSchemaNode root) throws HyracksDataException {
        List<AbstractSchemaNode> nodes = preOrder(root);
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        try {
            write(nodes, storage.getDataOutput());
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        return storage;
    }

    public static void write(ObjectSchemaNode root, DataOutput output) throws IOException {
        write(preOrder(root), output);
    }

    private static void write(List<AbstractSchemaNode> nodes, DataOutput output) throws IOException {
        int count = 0;
        for (AbstractSchemaNode node : nodes) {
            count += node.isNullable() ? 1 : 0;
        }
        output.writeInt(count);
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).isNullable()) {
                output.writeInt(i);
            }
        }
    }

    /**
     * Marks the nodes of {@code root} listed in {@code serialized}; a null or empty value marks nothing.
     */
    public static void apply(ObjectSchemaNode root, IValueReference serialized) throws HyracksDataException {
        if (serialized == null || serialized.getLength() == 0) {
            return;
        }
        ByteArrayAccessibleInputStream in = new ByteArrayAccessibleInputStream(serialized.getByteArray(),
                serialized.getStartOffset(), serialized.getLength());
        try {
            read(root, new DataInputStream(in));
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    public static void read(ObjectSchemaNode root, DataInput input) throws IOException {
        List<AbstractSchemaNode> nodes = preOrder(root);
        int count = input.readInt();
        for (int i = 0; i < count; i++) {
            int index = input.readInt();
            // A stale entry (index past this tree) is ignored rather than failing the whole schema
            if (index >= 0 && index < nodes.size()) {
                nodes.get(index).setNullable();
            }
        }
    }

    private static List<AbstractSchemaNode> preOrder(ObjectSchemaNode root) {
        List<AbstractSchemaNode> nodes = new ArrayList<>();
        collect(root, nodes);
        return nodes;
    }

    private static void collect(AbstractSchemaNode node, List<AbstractSchemaNode> nodes) {
        if (node == null) {
            return;
        }
        nodes.add(node);
        switch (node.getTypeTag()) {
            case OBJECT:
                for (AbstractSchemaNode child : ((ObjectSchemaNode) node).getChildren()) {
                    collect(child, nodes);
                }
                break;
            case ARRAY:
            case MULTISET:
                collect(((AbstractCollectionSchemaNode) node).getItemNode(), nodes);
                break;
            case UNION:
                for (AbstractSchemaNode child : ((UnionSchemaNode) node).getChildren().values()) {
                    collect(child, nodes);
                }
                break;
            default:
                break;
        }
    }
}
