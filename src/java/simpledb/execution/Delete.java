package simpledb.execution;

import simpledb.common.Database;
import simpledb.common.DbException;
import simpledb.common.Type;
import simpledb.storage.BufferPool;
import simpledb.storage.IntField;
import simpledb.storage.Tuple;
import simpledb.storage.TupleDesc;
import simpledb.transaction.TransactionAbortedException;
import simpledb.transaction.TransactionId;

import java.io.IOException;

/**
 * The delete operator. Delete reads tuples from its child operator and removes
 * them from the table they belong to.
 */
public class Delete extends Operator {

    private static final long serialVersionUID = 1L;
    private final TransactionId tid;
    private OpIterator child;
    private boolean hasDeleted;
    // private final TupleDesc tupleDesc;

    /**
     * Constructor specifying the transaction that this delete belongs to as
     * well as the child to read from.
     * 
     * @param t
     *            The transaction this delete runs in
     * @param child
     *            The child operator from which to read tuples for deletion
     */
    public Delete(TransactionId t, OpIterator child) {
        // some code goes here
        this.tid = t;
        this.child = child;
        this.hasDeleted = false;
        //this.tupleDesc = new TupleDesc(new Type[]{Type.INT_TYPE});
    }

    public TupleDesc getTupleDesc() {
        // some code goes here
        //return tupleDesc;
        return new TupleDesc(new Type[]{Type.INT_TYPE});
    }

    public void open() throws DbException, TransactionAbortedException {
        // some code goes here
        child.open();
        super.open();
        hasDeleted = false;
    }

    public void close() {
        // some code goes here
        super.close();
        child.close();
    }

    public void rewind() throws DbException, TransactionAbortedException {
        // some code goes here
        //throw new UnsupportedOperationException("Delete operator cannot be rewound");
        child.rewind();
        hasDeleted = false;
    }

    /**
     * Deletes tuples as they are read from the child operator. Deletes are
     * processed via the buffer pool (which can be accessed via the
     * Database.getBufferPool() method.
     * 
     * @return A 1-field tuple containing the number of deleted records.
     * @see Database#getBufferPool
     * @see BufferPool#deleteTuple
     */
    protected Tuple fetchNext() throws TransactionAbortedException, DbException {
        if (hasDeleted) {
            return null; // Ensure deletion happens only once
        }
        //hasDeleted = true;

        int count = 0;
        BufferPool bufferPool = Database.getBufferPool();

        while (child.hasNext()) {
            Tuple t = child.next();
            try {
                bufferPool.deleteTuple(tid, t);
                count++;
            } catch (IOException e) {
                throw new DbException("Failed to delete tuple: " + e.getMessage());
            }
        }

        Tuple result = new Tuple(getTupleDesc());
        result.setField(0, new IntField(count));
        hasDeleted = true;
        return result;
    }

        
        // Ensure child is initialized and opened
        /* 
        if (child == null) {
            throw new DbException("Child operator is not initialized.");
        }
        */

        /*

        try {
            child.open(); // Open the child operator/iterator
        } catch (DbException e) {
            throw new DbException("Error opening child iterator: " + e.getMessage());
        }

        try {
            // Iterate through child and perform deletions
            while (child.hasNext()) {
                Tuple tuple = child.next();
                if (tuple != null) {
                    // Synchronize deletion to handle concurrency in multi-threaded tests
                    synchronized (bufferPool) {
                        bufferPool.deleteTuple(tid, tuple);
                        count++;
                    }
                } else {
                    throw new DbException("Tuple to delete is null.");
                }
            }
        } catch (TransactionAbortedException e) {
            throw new DbException("Transaction aborted while processing child: " + e.getMessage());
        } catch (DbException e) {
            throw new DbException("Database exception occurred while processing child: " + e.getMessage());
        } catch (Exception e) {
            throw new DbException("Deletion failed due to unexpected error: " + e.getMessage());
        }
    
        
        try {
            while (child.hasNext()) {
                Tuple tuple = child.next();
                if (tuple != null) {
                    bufferPool.deleteTuple(tid, tuple);
                    count++;
                } else {
                    throw new DbException("Tuple to delete is null");
                }
            }
        } catch (TransactionAbortedException | DbException e) {
            throw new DbException("Error while processing child : " + e.getMessage());
        } catch (Exception e) {
            throw new DbException("Deletion failed due to unexpected error: " + e.getMessage());
        }

        // Return a tuple containing the count of deleted records
        Tuple result = new Tuple(tupleDesc);
        result.setField(0, new IntField(count));
        return result;
    }
    */


    @Override
    public OpIterator[] getChildren() {
        // some code goes here
        return new OpIterator[]{child};
    }

    @Override
    public void setChildren(OpIterator[] children) {
        // some code goes here
        /*
        if (children.length == 1) {
            this.child = children[0];
        } else {
            throw new IllegalArgumentException("Expected one child operator");
        }
        */
        if (children.length > 0) {
            this.child = children[0];
        }
    }
}
