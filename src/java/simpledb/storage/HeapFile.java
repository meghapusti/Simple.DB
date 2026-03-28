package simpledb.storage;

import simpledb.common.Database;
import simpledb.common.DbException;
import simpledb.common.Debug;
import simpledb.common.Permissions;
import simpledb.transaction.TransactionAbortedException;
import simpledb.transaction.TransactionId;

import java.io.*;
import java.util.*;

/**
 * HeapFile is an implementation of a DbFile that stores a collection of tuples
 * in no particular order. Tuples are stored on pages, each of which is a fixed
 * size, and the file is simply a collection of those pages. HeapFile works
 * closely with HeapPage. The format of HeapPages is described in the HeapPage
 * constructor.
 *
 * @see HeapPage#HeapPage
 * @author Sam Madden
 */
public class HeapFile implements DbFile {

    /**
     * Constructs a heap file backed by the specified file.
     *
     * @param f
     *            the file that stores the on-disk backing store for this heap
     *            file.
     */

    private final File file;
    private final TupleDesc tupleDesc;

    public HeapFile(File f, TupleDesc td) {
        // some code goes here
        this.file = f;
        this.tupleDesc = td;
    }

    /**
     * Returns the File backing this HeapFile on disk.
     *
     * @return the File backing this HeapFile on disk.
     */
    public File getFile() {
        // some code goes here
        return this.file;
    }

    /**
     * Returns an ID uniquely identifying this HeapFile. Implementation note:
     * you will need to generate this tableid somewhere to ensure that each
     * HeapFile has a "unique id," and that you always return the same value for
     * a particular HeapFile. We suggest hashing the absolute file name of the
     * file underlying the heapfile, i.e. f.getAbsoluteFile().hashCode().
     *
     * @return an ID uniquely identifying this HeapFile.
     */
    public int getId() {
        // some code goes here
        //throw new UnsupportedOperationException("implement this");
        return file.getAbsoluteFile().hashCode();
    }

    /**
     * Returns the TupleDesc of the table stored in this DbFile.
     *
     * @return TupleDesc of this DbFile.
     */
    public TupleDesc getTupleDesc() {
        // some code goes here
        //throw new UnsupportedOperationException("implement this");
        return this.tupleDesc;
    }

    // see DbFile.java for javadocs
    public Page readPage(PageId pid) throws IllegalArgumentException {
        // some code goes here
        int pageSize = BufferPool.getPageSize();
        int offset = pid.getPageNumber() * pageSize;
        byte[] data = new byte[pageSize];

        try {
            if (pid.getPageNumber() == numPages()) {
                Page page = new HeapPage((HeapPageId) pid, HeapPage.createEmptyPageData());
                writePage(page);
                return page;
            } else if (pid.getPageNumber() < numPages()) {
                RandomAccessFile raf = new RandomAccessFile(this.file, "r");
                raf.seek(offset);
                raf.read(data);
                raf.close();
                return new HeapPage((HeapPageId) pid, data);
            } else {
                throw new NoSuchElementException();
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Error reading page.", e);
        }
        //return null;
    }

    // see DbFile.java for javadocs
    public void writePage(Page page) throws IOException {
        // some code goes here
        // not necessary for lab1
        int pageSize = BufferPool.getPageSize();
        byte[] data = page.getPageData();

        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            int offset = page.getId().getPageNumber() * pageSize;
            raf.seek(offset);
            raf.write(data);
        }
    }

    /**
     * Returns the number of pages in this HeapFile.
     */
    public int numPages() {
        // some code goes here
        return (int) (file.length() / BufferPool.getPageSize());
    }

    // see DbFile.java for javadocs
    public List<Page> insertTuple(TransactionId tid, Tuple t)
            throws DbException, IOException, TransactionAbortedException {
        // some code goes here
        //return null;
        // not necessary for lab1
        List<Page> modifiedPages = new ArrayList<>();
        
        for (int i = 0; i < numPages(); i++) {
            HeapPageId pid = new HeapPageId(getId(), i);
            HeapPage page = (HeapPage) Database.getBufferPool().getPage(tid, pid, Permissions.READ_ONLY);

            if (page.getNumEmptySlots() > 0) {
                page = (HeapPage)Database.getBufferPool().getPage(tid, pid, Permissions.READ_WRITE);
                page.insertTuple(t);
                modifiedPages.add(page);
                break;
            } else {
                Database.getBufferPool().unsafeReleasePage(tid, pid);
            }
        }

        if (modifiedPages.isEmpty()) {
            HeapPage newPage = new HeapPage(new HeapPageId(getId(), numPages()), new byte[BufferPool.getPageSize()]);
            newPage.insertTuple(t);
            writePage(newPage);
            modifiedPages.add(newPage);
        }

        return modifiedPages;
    }

    // see DbFile.java for javadocs
    public ArrayList<Page> deleteTuple(TransactionId tid, Tuple t) throws DbException,
            TransactionAbortedException {
        // some code goes here
        ArrayList<Page> modifiedPages = new ArrayList<>();
        RecordId rid = t.getRecordId();
        if (rid == null) {
            throw new DbException("Tuple does not have a valid RecordId.");    
        }
        HeapPageId pid = (HeapPageId) rid.getPageId();
    
        for (int i = 0; i < numPages(); i++) {
            if (i == pid.getPageNumber()) {
                HeapPage page = (HeapPage) Database.getBufferPool().getPage(tid, pid, Permissions.READ_WRITE);
                page.deleteTuple(t);
                modifiedPages.add(page);
            }
        }
        return modifiedPages;
        //return null;
        // not necessary for lab1
    }

    // see DbFile.java for javadocs
    public DbFileIterator iterator(TransactionId tid) {
        // some code goes here
        //return null;
        return new AbstractDbFileIterator() {
            private int pageIndex = 0;
            private Iterator<Tuple> tupleIter;
            private final int tableId = getId();
            private final int pageNum = numPages();

            @Override
            public void open() throws DbException, TransactionAbortedException {
                PageId pid = new HeapPageId(tableId, pageIndex);
                HeapPage page = (HeapPage) Database.getBufferPool().getPage(tid, pid, Permissions.READ_ONLY);
                tupleIter = page.iterator();
            }
    
            @Override
            protected Tuple readNext() throws DbException, TransactionAbortedException {
                if (tupleIter == null) return null;
                if (tupleIter.hasNext())
                    return tupleIter.next();
    
                while (pageIndex < pageNum - 1) {
                    pageIndex++;
                    open();
                    if (tupleIter == null) return null;
                    if (tupleIter.hasNext())
                        return tupleIter.next();
                }
                return null;
            }
    
            @Override
            public void close() {
                super.close();
                tupleIter = null;
                pageIndex = 0;
            }
    
            @Override
            public void rewind() throws DbException, TransactionAbortedException {
                close();
                open();
            }
        };
    }
    
}