package didameetings.server;

import java.util.ArrayList;
import java.util.Hashtable;


public class PaxosLog {
    private Hashtable<Integer, PaxosInstance>  log;
     
    public PaxosLog() {
	    this.log = new Hashtable<Integer, PaxosInstance>();
    }

    public synchronized int length() {
        return this.log.size();
    }
    
    public synchronized PaxosInstance getEntry(int position) {
        return this.log.get(position);
    }
   
   
    public synchronized PaxosInstance testAndSetEntry(int position) {
        PaxosInstance entry = this.log.get(position);

        if (entry == null){
            //System.out.println("Starting a new Paxos with instance id: " + position);
            entry = new PaxosInstance(position);
            this.log.put(position, entry);
        }

        this.notifyAll();
        return entry;
    }

    public synchronized ArrayList<PaxosInstance> testAndSetNonDecidedEntries(int position) {
        ArrayList<PaxosInstance> entries = new ArrayList<>();

        for (int nb_done_entries = log.size(); nb_done_entries < position; nb_done_entries++) {
            PaxosInstance e = testAndSetEntry(nb_done_entries);
            if (e.decided == false) {
                entries.add(e);
            }
        }
        
        return entries;
    }

    public synchronized int getFirstNonDecidedEntry(int min) {
        for (int i = min, len = log.size(); i < len; i++) {
            if (this.log.get(i) != null &&  this.log.get(i).decided == false) {
                return i;
            }
        }

        return -1;
    }

}
