
package didameetings.server;

import java.util.Comparator;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public class RequestHistory {
    public ConcurrentHashMap<Integer, RequestRecord> pending;
    private ConcurrentHashMap<Integer, RequestRecord> decided;
    private ConcurrentHashMap<Integer, RequestRecord> processed;

    public class RecordComparator implements Comparator<Map.Entry<Integer, RequestRecord>> {
        @Override
        public int compare(Map.Entry<Integer, RequestRecord> e1, Map.Entry<Integer, RequestRecord> e2) {
            return Long.compare(e1.getValue().getId(), e2.getValue().getId());
        }
    }

    
     
    public RequestHistory() {
	    this.pending = new ConcurrentHashMap<Integer, RequestRecord>();
        this.decided = new ConcurrentHashMap<Integer, RequestRecord>();
        this.processed = new ConcurrentHashMap<Integer, RequestRecord>();
    }

    public boolean hasPendingRequests() {
        return pending.size() > 0;
    }

    public synchronized RequestRecord getIfPending(int requestid) {
	    Integer id = new Integer(requestid);
        return this.pending.get(id);
    }

    public synchronized RequestRecord getIfDecided(int requestid) {
	    Integer id = new Integer(requestid);
        return this.decided.get(id);
    }
   
    public synchronized RequestRecord getFirstPending() {
        Entry<Integer, RequestRecord> entry  = pending.entrySet().iterator().next();

        if (entry==null) return null;
        return entry.getValue();
    }
   
    public synchronized RequestRecord getIfProcessed(int requestid) {
	Integer id = new Integer(requestid);
        return this.processed.get(id);
    }
   
    public synchronized RequestRecord getIfExists(int requestid) {
        RequestRecord record;
	Integer id = new Integer(requestid);

	record = this.pending.get(id);
	if (record == null)
	    record = this.processed.get(id);
	return record;
    }
   
    public synchronized void addToPending(int requestid, RequestRecord record) {
	Integer id = new Integer(requestid);
	
    if (this.decided.get(requestid) != null) return;
	this.pending.put (id, record);
    this.notifyAll();
    }

    public synchronized RequestRecord moveToDecided(int requestid) {
	    Integer id = new Integer(requestid);
        RequestRecord record = this.pending.remove(id);
        if (record != null) {
            this.decided.put (id, record);
        } 
        return record;
    }

    public synchronized RequestRecord moveToPending(int requestid) {
	    Integer id = new Integer(requestid);
        RequestRecord record = this.decided.remove(id);
        this.pending.put (id, record);
        return record;
    }

    public synchronized RequestRecord moveToProcessed(int requestid) {
	Integer id = new Integer(requestid);
        RequestRecord record = this.decided.remove(id);
    if (record != null) {
        this.processed.put (id, record);
    }
	return record;
    }

   
        
}
