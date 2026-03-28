package simpledb.storage;

import simpledb.common.Database;
import simpledb.common.Permissions;
import simpledb.common.DbException;
import simpledb.common.DeadlockException;
import simpledb.transaction.TransactionAbortedException;
import simpledb.transaction.TransactionId;
import simpledb.storage.PageId;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * BufferPool manages the reading and writing of pages into memory from disk.
 * Access methods call into it to retrieve pages, and it fetches pages from the appropriate location.
 * The BufferPool is also responsible for locking; when a transaction fetches a page,
 * BufferPool checks that the transaction has the appropriate locks to read/write the page.
 */
public class BufferPool {
    /** Bytes per page, including header. */
    private static final int DEFAULT_PAGE_SIZE = 4096;
    public static final int DEFAULT_PAGES = 50;
    private static int pageSize = DEFAULT_PAGE_SIZE;

    private final int numPages;
    private ConcurrentHashMap<PageId, Page> bufferCache;
    private final LockManager lockManager;

    /**
     * Creates a BufferPool that caches up to numPages pages.
     *
     * @param numPages maximum number of pages in this buffer pool.
     */
    public BufferPool(int numPages) {
        this.numPages = numPages;
        this.bufferCache = new ConcurrentHashMap<>();
        this.lockManager = new LockManager();
    }

    public static int getPageSize() {
        return pageSize;
    }

    public static void setPageSize(int pageSize) {
        BufferPool.pageSize = pageSize;
    }

    public static void resetPageSize() {
        BufferPool.pageSize = DEFAULT_PAGE_SIZE;
    }

    /**
     * Retrieve the specified page with the associated permissions.
     */
    public Page getPage(TransactionId tid, PageId pid, Permissions perm)
            throws TransactionAbortedException, DbException {
        if (perm == Permissions.READ_ONLY) {
            lockManager.acquireReadLockForTransaction(tid, pid);
        } else if (perm == Permissions.READ_WRITE) {
            lockManager.acquireWriteLockForTransaction(tid, pid);
        } else {
            throw new DbException("Permission Invalid");
        }

        synchronized (this) {
            if (bufferCache.containsKey(pid)) {
                Page page = bufferCache.get(pid); 
                bufferCache.remove(pid);
                bufferCache.put(pid, page);
                return page;
            }

            Page newPage = Database.getCatalog().getDatabaseFile(pid.getTableId()).readPage(pid);

            if (numPages <= bufferCache.size()) {
                evictPage();
            }

            if (perm == Permissions.READ_WRITE) {
                newPage.markDirty(true, tid);
            }

            bufferCache.put(pid, newPage);
            return newPage;
        }
    }

    /**
     * Releases the lock on a page.
     */
    public void unsafeReleasePage(TransactionId tid, PageId pid) {
        lockManager.releaseLockForPage(tid, pid);
    }

    /**
     * Release all locks associated with a given transaction.
     */
    public void transactionComplete(TransactionId tid) {
        transactionComplete(tid, true);
    }

    /**
     * Commit or abort a given transaction; release all locks associated to the transaction.
     */
    public void transactionComplete(TransactionId tid, boolean commit) {
        /*
        lockManager.releaseAllLocks(tid);
        if (commit) {
            try {
                flushPages(tid);
            } catch (IOException e) {
                // Log error but proceed with lock release
            }
        } else {
            // For abort, discard changes (NO STEAL ensures no dirty pages are evicted)
            for (PageId pid : pageCache.keySet()) {
                Page page = pageCache.get(pid);
                if (page.isDirty() != null && page.isDirty().equals(tid)) {
                    pageCache.remove(pid);
                    lruCache.remove(pid);
                }
            }
        }
        */
        if (lockManager.getLockedPagesForTransaction(tid) == null)
            return;
        Set<PageId> pageIds = lockManager.getLockedPagesForTransaction(tid);
        if (commit) {
            for (PageId pid : pageIds) {
                try {
                    flushPage(pid);
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        } else {
            for (PageId pid : pageIds)
                discardPage(pid);
        }
        lockManager.releaseAllLocksForTransaction(tid);
    }

    /** Return true if the specified transaction has a lock on the specified page */
    public boolean holdsLock(TransactionId tid, PageId pid) {
        return lockManager.isLockHeldByTransaction(tid, pid);
    }

    public void insertTuple(TransactionId tid, int tableId, Tuple t)
            throws DbException, IOException, TransactionAbortedException {
        DbFile file = Database.getCatalog().getDatabaseFile(tableId);
        List<Page> modifiedPages = file.insertTuple(tid, t);
        for (Page page : modifiedPages) {
            page.markDirty(true, tid);
            if (!bufferCache.containsKey(page.getId()) && bufferCache.size() >= numPages) {
                evictPage();
            }
            bufferCache.remove(page.getId());
            bufferCache.put(page.getId(), page);
        }
    }

    /**
     * Remove the specified tuple from the buffer pool.
     */
    public void deleteTuple(TransactionId tid, Tuple t)
            throws DbException, IOException, TransactionAbortedException {
        int tableId = t.getRecordId().getPageId().getTableId();
        DbFile file = Database.getCatalog().getDatabaseFile(tableId);
        List<Page> modifiedPages = file.deleteTuple(tid, t);
        for (Page page : modifiedPages) {
            page.markDirty(true, tid);
            if (!bufferCache.containsKey(page.getId()) && bufferCache.size() >= numPages) {
                evictPage();
            }
            bufferCache.remove(page.getId());
            bufferCache.put(page.getId(), page);
        }
    }

    /**
     * Flush all dirty pages to disk.
     */
    public synchronized void flushAllPages() throws IOException {
        for (Page p : bufferCache.values()) {
            if (p.isDirty() != null) {
                flushPage(p.getId());
            }
        }
    }

    /**
     * Remove the specific page id from the buffer pool.
     */
    public synchronized void discardPage(PageId pid) {
            if (pid == null) {
                return;
            }
            bufferCache.remove(pid);
    }

    /**
     * Flushes a certain page to disk
     */
    private synchronized void flushPage(PageId pid) throws IOException {
            Page page = bufferCache.get(pid);
            if (bufferCache.containsKey(pid)) {
                TransactionId dirty = page.isDirty();
                if (dirty != null) {
                    DbFile file = Database.getCatalog().getDatabaseFile(pid.getTableId());
                    file.writePage(page);
                    page.markDirty(false, null);
                }
            }
    }

    /**
     * Write all pages of the specified transaction to disk.
     */
    public synchronized void flushPages(TransactionId tid) throws IOException {
        if (lockManager.getLockedPagesForTransaction(tid) == null)
            return;
        for (PageId pid : lockManager.getLockedPagesForTransaction(tid)) {
            flushPage(pid);
        }
    }

    /**
     * Discards a page from the buffer pool.
     * Flushes the page to disk to ensure dirty pages are updated on disk.
     */
    private synchronized void evictPage() throws DbException {
            Iterator<PageId> iterator = bufferCache.keySet().iterator();
            Page lruPage = null;
            while (iterator.hasNext()) {
                Page page = bufferCache.get(iterator.next());
                if (page.isDirty() == null) {
                    lruPage = page;
                }
            }

            if (lruPage == null) {
                throw new DbException("There are no pages to evict in the buffer pool.");
            }

            try {
                flushPage(lruPage.getId());
            } catch (IOException e) {
                throw new DbException("Page could not be flushed.");
            }
            bufferCache.remove(lruPage.getId());
        }
    }


    class LockManager {
        Map<PageId, PageLock> pageLocks;
        Map<TransactionId, Set<PageId>> pagesLockedByTransaction;
        Map<TransactionId, Set<TransactionId>> dependencyGraph;
    
        public LockManager() {
            pageLocks = new HashMap<PageId, PageLock>();
            dependencyGraph = new HashMap<TransactionId, Set<TransactionId>>();
            pagesLockedByTransaction = new HashMap<TransactionId, Set<PageId>>();
        }
    
        public void acquireReadLockForTransaction(TransactionId tid, PageId pid)
                throws TransactionAbortedException {
            PageLock lock;
            synchronized (this) {
                lock = getOrCreatePageLock(pid);
                if (lock.isHeldBy(tid)) return;
                if (!lock.getHolders().isEmpty() && lock.getIsExclusiveLock()) {
                    dependencyGraph.put(tid, lock.getHolders());
                    if (detectDeadlock(tid)) {
                        dependencyGraph.remove(tid);
                        throw new TransactionAbortedException();
                    }
                }
            }
            lock.acquireReadLock(tid);
            synchronized (this) {
                dependencyGraph.remove(tid);
                getOrCreatePagesLockedByTransaction(tid).add(pid);
            }
        }
    
        public void acquireWriteLockForTransaction(TransactionId tid, PageId pid)
                throws TransactionAbortedException {
            PageLock lock;
            synchronized (this) {
                lock = getOrCreatePageLock(pid);
                if (lock.getIsExclusiveLock() && lock.isHeldBy(tid))
                    return;
                if (!lock.getHolders().isEmpty()){
                    dependencyGraph.put(tid, lock.getHolders());
                    if (detectDeadlock(tid)) {
                        dependencyGraph.remove(tid);
                        throw new TransactionAbortedException();
                    }
                }
            }
            lock.acquireWriteLock(tid);
            synchronized (this) {
                dependencyGraph.remove(tid);
                getOrCreatePagesLockedByTransaction(tid).add(pid);
            }
        }
    
        private PageLock getOrCreatePageLock(PageId pageId) {
            if (!pageLocks.containsKey(pageId))
                pageLocks.put(pageId, new PageLock());
            return pageLocks.get(pageId);
        }
    
        private Set<PageId> getOrCreatePagesLockedByTransaction(TransactionId tid) {
            if (!pagesLockedByTransaction.containsKey(tid))
                pagesLockedByTransaction.put(tid, new HashSet<PageId>());
            return pagesLockedByTransaction.get(tid);
        }
    
        public synchronized void releaseLockForPage(TransactionId tid, PageId pid) {
            if (!pageLocks.containsKey(pid)) return;
            PageLock lock = pageLocks.get(pid);
            lock.unlock(tid);
            pagesLockedByTransaction.get(tid).remove(pid);
        }
    
        public synchronized void releaseAllLocksForTransaction(TransactionId tid) {
            if (!pagesLockedByTransaction.containsKey(tid)) return;
            Set<PageId> pages = pagesLockedByTransaction.get(tid);
            for (Object pid : pages.toArray()) {
                releaseLockForPage(tid, ((PageId) pid));
            }
            pagesLockedByTransaction.remove(tid);
        }
    
        public boolean isLockHeldByTransaction(TransactionId tid, PageId pid) {
            return pagesLockedByTransaction.containsKey(tid)
                    && pagesLockedByTransaction.get(tid).contains(pid);
        }
    
        public Set<PageId> getLockedPagesForTransaction(TransactionId tid) {
            if (pagesLockedByTransaction.containsKey(tid))
                return pagesLockedByTransaction.get(tid);
            return null;
        }
    
        private boolean detectDeadlock(TransactionId tid) {
            Set<TransactionId> visited = new HashSet<TransactionId>();
            Queue<TransactionId> queue = new LinkedList<TransactionId>();
            visited.add(tid);
            queue.offer(tid);
            while (!queue.isEmpty()) {
                TransactionId currentTransaction = queue.poll();
                if (!dependencyGraph.containsKey(currentTransaction)) continue;
                for (TransactionId adj : dependencyGraph.get(currentTransaction)) {
                    if (adj.equals(currentTransaction)) continue;
    
                    if (!visited.contains(adj)) {
                        visited.add(adj);
                        queue.offer(adj);
                    } else {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    
    class PageLock {
        private Set<TransactionId> lockHolders;
        private Map<TransactionId, Boolean> pendingAcquirers;
        private boolean isExclusiveLock;
        private int readerCount;
        private int writerCount;
    
        public PageLock() {
            lockHolders = new HashSet<>();
            pendingAcquirers = new HashMap<>();
            isExclusiveLock = false;
            readerCount = 0;
            writerCount = 0;
        }
    
        public Set<TransactionId> getHolders() {
            return lockHolders;
        }
        
        public boolean getIsExclusiveLock() {
            return isExclusiveLock;
        }
        
        public Set<TransactionId> getAcquirers() {
            return pendingAcquirers.keySet();
        }
        
        public boolean isHeldBy(TransactionId tid) {
            return getHolders().contains(tid);
        }
    
        public void acquireReadLock(TransactionId tid) {
            if (lockHolders.contains(tid) && !isExclusiveLock) return;
            pendingAcquirers.put(tid, false);
            synchronized (this) {
                try {
                    while (writerCount != 0) this.wait();
                    ++readerCount;
                    lockHolders.add(tid);
                    isExclusiveLock = false;
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
            pendingAcquirers.remove(tid);
        }
    
        public void acquireWriteLock(TransactionId tid) {
            if (lockHolders.contains(tid) && isExclusiveLock) return;
            if (pendingAcquirers.containsKey(tid) && pendingAcquirers.get(tid)) return;
            pendingAcquirers.put(tid, true);
            synchronized (this) {
                try {
                    if (lockHolders.contains(tid)) {
                        while (lockHolders.size() > 1) {
                            this.wait();
                        }
                        releaseReadLockWithoutNotifyingAll(tid);
                    }
                    while (readerCount != 0 || writerCount != 0) this.wait();
                    ++writerCount;
                    lockHolders.add(tid);
                    isExclusiveLock = true;
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
            pendingAcquirers.remove(tid);
        }
    
        private void releaseReadLockWithoutNotifyingAll(TransactionId tid) {
            if (!lockHolders.contains(tid)) return;
            synchronized (this) {
                --readerCount;
                lockHolders.remove(tid);
            }
        }
    
        public void releaseReadLock(TransactionId tid) {
            if (!lockHolders.contains(tid)) return;
            synchronized (this) {
                --readerCount;
                lockHolders.remove(tid);
                notifyAll();
            }
        }
    
        public void releaseWriteLock(TransactionId tid) {
            if (!lockHolders.contains(tid)) return;
            if (!isExclusiveLock) return;
            synchronized (this) {
                --writerCount;
                lockHolders.remove(tid);
                notifyAll();
            }
        }
    
        public void unlock(TransactionId tid) {
            if (!isExclusiveLock)
                releaseReadLock(tid);
            else releaseWriteLock(tid);
        }
    }